# OrderGrid

A multi-service distributed commerce & fulfillment backend built with **.NET 11**, **C# 15**, and **[`BetterErrors` v2.0.0](https://github.com/ziaulhasanhamim/BetterErrors)** — zero exceptions for domain control flow, zero-boxing discriminated union `Result<T>` values, RFC 9457 `ProblemDetails` across every HTTP edge, transactional outbox relay, bounded `System.Threading.Channels` event bus, and Dead-Letter Queue (DLQ) replay.

`BetterErrors` 2.0.0 (including its Roslyn analyzer `BE0001`/`BE0003`/`BE0007`) is vendored in [`local-packages/`](local-packages/) with a self-contained [`nuget.config`](nuget.config), so fresh clones and CI build cleanly without external sibling paths.

## Architecture

```mermaid
flowchart LR
    Client([HTTP Client]) --> Gateway["OrderGrid.Gateway\n(Rate Limiter · Timeouts · Proxy)"]
    Gateway --> Orders["Orders.Service\n(State Machine · Concurrency · Outbox)"]
    Gateway --> Inventory["Inventory.Service\n(Lock Ledger · TTL Sweeper)"]
    Gateway --> Payments["Payments.Service\n(Idempotent Auth · Circuit Breaker)"]
    Gateway --> Notifications["Notifications.Worker\n(Delivery · DLQ Inspector)"]

    Orders -.->|OutboxDispatcher| Bus[("InMemoryEventBus\nBounded Channel + DLQ")]
    Inventory -.->|OutboxDispatcher| Bus
    Payments -.->|OutboxDispatcher| Bus

    Bus -->|OrderPlaced / Confirmed / Cancelled| Inventory
    Bus -->|StockReserved| Payments
    Bus -->|StockReserved / Rejected / Payment*| Orders
    Bus -->|OrderConfirmed / Cancelled / Queued| Notifications
```

### Order Fulfillment Saga Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Orders.Service
    participant I as Inventory.Service
    participant P as Payments.Service
    participant N as Notifications.Worker

    C->>O: POST /api/v1/orders (Idempotency-Key)
    O->>O: Validate & save (AwaitingStock) + enqueue OrderPlaced
    O-->>C: 201 Created + X-Correlation-Id

    O-)I: OrderPlaced (via Outbox)
    alt Stock available
        I->>I: Atomic lock-guarded hold (with TTL)
        I-)O: StockReserved
        I-)P: StockReserved
        P->>P: Retry + CircuitBreaker authorize
        alt Payment authorized
            P-)O: PaymentAuthorized
            O->>O: Confirm order (Version++)
            O-)I: OrderConfirmed (commit hold)
            O-)N: OrderConfirmed (send receipt)
        else Payment declined / failed
            P-)O: PaymentFailed
            P-)I: PaymentFailed (release hold)
            O->>O: Cancel order
            O-)N: OrderCancelled
        end
    else Insufficient stock / unknown SKU
        I-)O: StockRejected
        O->>O: Cancel order
        O-)N: OrderCancelled
    end
```

## Solution Structure

| Project | Responsibility |
| --- | --- |
| `src/OrderGrid.Contracts` | Versioned `v1` integration events, request/response DTOs, `OrderStatus`, and dot-delimited `ErrorCodes` |
| `src/OrderGrid.BuildingBlocks` | `ResultHttpExtensions` (RFC 9457 `ProblemDetails`), `CorrelationIdMiddleware`, `IdempotencyEndpointFilter`, `OutboxDispatcherService`, bounded-channel `InMemoryEventBus` + `IDeadLetterQueue` replay, `CircuitBreaker`, `RetryPolicy`, and `OrderGridDiagnostics` (`ActivitySource` + `Meter`) |
| `src/OrderGrid.Orders.Service` | Minimal API microservice, explicit state machine (`Pending → AwaitingStock → AwaitingPayment → Confirmed \| Cancelled \| Failed`), optimistic concurrency (`Version`), cursor/page listing, and saga orchestrator |
| `src/OrderGrid.Inventory.Service` | Minimal API microservice, `Lock`-guarded stock ledger preventing concurrent oversells, atomic multi-SKU reservations, and background `ReservationExpiryWorker` TTL sweeper |
| `src/OrderGrid.Payments.Service` | Minimal API microservice, idempotent authorize/refund engine, deterministic fault injection (`decline`, `transient-once`, `transient-always`, `timeout`, or sentinel amounts `402`/`503`/`504`), protected by `CircuitBreaker` + `RetryPolicy` |
| `src/OrderGrid.Notifications.Worker` | Lifecycle event consumer with retry/backoff, poison-message simulation hooks, and `/api/v1/dlq` inspection + replay endpoints |
| `src/OrderGrid.Gateway` | Edge API gateway / BFF with `IHttpClientFactory`, sliding-window rate limiting (`429 ProblemDetails`), request timeouts (`408 ProblemDetails`), correlation ID propagation, and aggregated `/health/ready` |
| `src/OrderGrid.Host` | Single-process host wiring all four services over the shared in-memory `Channel` bus for zero-dependency local runs and demos |
| `tests/OrderGrid.Tests.Unit` | 15 xUnit tests covering state machine transitions, concurrency conflicts, 32-way concurrent stock race, TTL expiry, `ProblemDetails` mapping, `OutboxDispatcher` dead-lettering, `IdempotencyStore`, and `CircuitBreaker` state transitions |
| `tests/OrderGrid.Tests.Integration` | 9 xUnit tests running the full end-to-end saga pipeline (happy path, OOS rejection, payment compensation, transient retry, DLQ replay) plus real HTTP contract tests via `WebApplicationFactory<OrdersAppService>` |

## `BetterErrors` v2.0.0 Highlights

- **Compile-time safety:** `TreatWarningsAsErrors=true` runs `BetterErrors.Analyzers` across every project (catching `BE0001` ignored `Result` values and `BE0003` uninitialized `default(Result)` values during development).
- **Zero-boxing C# 15 union pattern matching:** Service handlers and HTTP mapping switch directly on `Result<T>` (`T value`, `Fault fault`, `Unit`).
- **Structured RFC 9457 `ProblemDetails`:** `ResultHttpExtensions` translates `Fault.ToHttpStatusCode()`, `Fault.Code`, `Fault.Category`, `Fault.IsRetryable`, `Fault.Help`, `CorrelationId`, `ValidationError.Errors`, and flattened `AggregateError` chains automatically.
- **No exceptions for control flow:** `CircuitBreaker` and `RetryPolicy` compose strictly on `Result<T>` and `Fault.IsRetryable`.

## Build & Test

Requires **.NET SDK 11.0+**.

```bash
dotnet restore OrderGrid.sln
dotnet build OrderGrid.sln -c Release --no-restore
dotnet test OrderGrid.sln -c Release --no-build --verbosity minimal
```

Latest verified Release run:

```text
Build succeeded.
    0 Warning(s)
    0 Error(s)

Passed!  - Failed:     0, Passed:    15, Skipped:     0, Total:    15, Duration: 55 ms - OrderGrid.Tests.Unit.dll (net11.0)
Passed!  - Failed:     0, Passed:     9, Skipped:     0, Total:     9, Duration: 313 ms - OrderGrid.Tests.Integration.dll (net11.0)
```

## Running Locally

### All-in-one host (fastest, shared in-memory bus)

```bash
dotnet run --project src/OrderGrid.Host
```

Try a quick order against the host:

```bash
curl -sS -X POST http://localhost:5000/api/v1/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-order-1" \
  -H "X-Correlation-Id: demo-corr-1" \
  -d '{"customerId":"alice@example.com","items":[{"sku":"SKU-LAPTOP-PRO","quantity":1,"unitPrice":1999.00}]}'
```

Inspect system overview, inventory, payments, notifications, or DLQ:

- `GET /api/v1/system/overview`
- `GET /api/v1/inventory`
- `GET /api/v1/orders`
- `GET /api/v1/notifications`
- `GET /api/v1/dlq` / `POST /api/v1/dlq/{id}/replay`
- `GET /openapi/v1.json`

### Multi-container via Docker Compose

```bash
docker compose up --build
```

Include the optional PostgreSQL container profile when wiring persistent stores:

```bash
docker compose --profile postgres up --build
```

## Design Trade-offs & Production Notes

- **In-memory adapters by default:** `InMemoryOutboxStore`, `InMemoryEventBus`, `InMemoryDeadLetterQueue`, `InMemoryIdempotencyStore`, and service repositories sit behind narrow interfaces (`IOutboxStore`, `IEventBus`, `IDeadLetterQueue`, `IIdempotencyStore`, `IOrderRepository`) so the entire saga runs with zero external broker or database. Swap them with PostgreSQL (EF Core/Dapper), Redis, and RabbitMQ/Kafka in production.
- **Process boundary in standalone Compose mode:** Each service container exposes its own HTTP API and runs its own local in-memory event bus until a shared broker adapter (e.g., RabbitMQ/Kafka) is plugged in behind `IEventBus`. `OrderGrid.Host` shares a single in-process `Channel` bus across all services so full async sagas execute end-to-end out of the box.
- **Outbox & consumer idempotency:** State transitions, reservations, payment authorization, and release handlers are idempotent against duplicate event delivery, matching real at-least-once broker semantics.

## License

MIT — see [LICENSE](LICENSE).
