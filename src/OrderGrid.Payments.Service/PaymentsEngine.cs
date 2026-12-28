using BetterErrors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Payments.Service;

/// <summary>
/// Deterministic fault-injection modes for testing retries, compensation sagas, and circuit breakers.
/// Can be passed via request/event <c>FaultMode</c>, header, or sentinel amounts.
/// </summary>
public static class PaymentFaultModes
{
    public const string Decline = "decline";
    public const string TransientOnce = "transient-once";
    public const string TransientAlways = "transient-always";
    public const string Timeout = "timeout";

    public static string? Resolve(AuthorizePaymentRequest request)
    {
        if (!string.IsNullOrWhiteSpace(request.FaultMode))
        {
            return request.FaultMode.Trim().ToLowerInvariant();
        }

        // Sentinel test amounts allow quick fault-injection demos from any HTTP client.
        return request.Amount switch
        {
            402.00m => Decline,
            503.00m => TransientAlways,
            504.00m => Timeout,
            _ => null
        };
    }
}

/// <summary>
/// Idempotent payment authorization &amp; refund engine protected by an explicit <see cref="CircuitBreaker"/>
/// and exponential-backoff <see cref="RetryPolicy"/>.
/// </summary>
public sealed class PaymentsEngine
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, PaymentEntry> _byId = [];
    private readonly Dictionary<Guid, PaymentEntry> _byOrderId = [];
    private readonly Dictionary<Guid, int> _attemptCounts = [];
    private readonly TimeProvider _timeProvider;
    private readonly CircuitBreaker _gatewayBreaker;
    private readonly RetryOptions _retryOptions;

    public PaymentsEngine(
        TimeProvider? timeProvider = null,
        CircuitBreaker? gatewayBreaker = null,
        RetryOptions? retryOptions = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _gatewayBreaker = gatewayBreaker ?? new CircuitBreaker(
            "payments-processor",
            new CircuitBreakerOptions(FailureThreshold: 3, BreakDuration: TimeSpan.FromSeconds(10)),
            _timeProvider);
        _retryOptions = retryOptions ?? new RetryOptions(MaxAttempts: 3, BaseDelay: TimeSpan.FromMilliseconds(15));
    }

    public CircuitState ProcessorCircuitState => _gatewayBreaker.State;

    public async Task<Result<PaymentResponse>> AuthorizeAsync(
        AuthorizePaymentRequest request,
        CancellationToken cancellationToken = default)
    {
        if (request.OrderId == Guid.Empty)
        {
            return Fault.Validation("orderId", "Order ID is required.")
                .WithCode(ErrorCodes.Payments.InvalidAmount);
        }

        if (request.Amount <= 0)
        {
            return Fault.Validation("amount", "Payment amount must be greater than zero.")
                .WithCode(ErrorCodes.Payments.InvalidAmount);
        }

        lock (_gate)
        {
            if (_byOrderId.TryGetValue(request.OrderId, out var existing))
            {
                return existing.ToResponse(); // idempotent authorization per order
            }
        }

        var faultMode = PaymentFaultModes.Resolve(request);

        var processorResult = await RetryPolicy.ExecuteAsync(
            (attempt, ct) => _gatewayBreaker.ExecuteAsync(
                _ => InvokeProcessorAsync(request, faultMode, attempt),
                ct),
            _retryOptions,
            cancellationToken);

        var now = _timeProvider.GetUtcNow();

        if (processorResult is Guid authId)
        {
            var entry = new PaymentEntry
            {
                Id = authId,
                OrderId = request.OrderId,
                Amount = request.Amount,
                Currency = string.IsNullOrWhiteSpace(request.Currency) ? "USD" : request.Currency.Trim().ToUpperInvariant(),
                Status = PaymentStatus.Authorized,
                CreatedAt = now,
                UpdatedAt = now
            };

            lock (_gate)
            {
                _byId[entry.Id] = entry;
                _byOrderId[entry.OrderId] = entry;
            }

            OrderGridDiagnostics.PaymentsAuthorized.Add(1);
            return entry.ToResponse();
        }

        var fault = processorResult.Error;
        var declined = new PaymentEntry
        {
            Id = Guid.NewGuid(),
            OrderId = request.OrderId,
            Amount = request.Amount,
            Currency = string.IsNullOrWhiteSpace(request.Currency) ? "USD" : request.Currency.Trim().ToUpperInvariant(),
            Status = PaymentStatus.Declined,
            FailureReason = fault.Message,
            FailureCode = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value,
            CreatedAt = now,
            UpdatedAt = now
        };

        lock (_gate)
        {
            _byId[declined.Id] = declined;
            _byOrderId[declined.OrderId] = declined;
        }

        OrderGridDiagnostics.PaymentsFailed.Add(1);
        return fault;
    }

    public Result<PaymentResponse> Refund(Guid paymentId, RefundPaymentRequest request)
    {
        lock (_gate)
        {
            if (!_byId.TryGetValue(paymentId, out var entry))
            {
                return Fault.NotFoundFor("Payment", paymentId).WithCode(ErrorCodes.Payments.NotFound);
            }

            if (entry.Status == PaymentStatus.Refunded)
            {
                return new ConflictError(
                    $"Payment '{paymentId}' has already been refunded.",
                    ErrorCodes.Payments.AlreadyRefunded);
            }

            if (entry.Status != PaymentStatus.Authorized)
            {
                return new ConflictError(
                    $"Payment '{paymentId}' cannot be refunded from status '{entry.Status}'.",
                    ErrorCodes.Payments.Declined);
            }

            entry.Status = PaymentStatus.Refunded;
            entry.FailureReason = request.Reason;
            entry.UpdatedAt = _timeProvider.GetUtcNow();
            OrderGridDiagnostics.PaymentsRefunded.Add(1);
            return entry.ToResponse();
        }
    }

    public Result<PaymentResponse> GetById(Guid paymentId)
    {
        lock (_gate)
        {
            return _byId.TryGetValue(paymentId, out var entry)
                ? entry.ToResponse()
                : Fault.NotFoundFor("Payment", paymentId).WithCode(ErrorCodes.Payments.NotFound);
        }
    }

    public Result<PaymentResponse> GetByOrderId(Guid orderId)
    {
        lock (_gate)
        {
            return _byOrderId.TryGetValue(orderId, out var entry)
                ? entry.ToResponse()
                : Fault.NotFoundFor("PaymentForOrder", orderId).WithCode(ErrorCodes.Payments.NotFound);
        }
    }

    private Task<Result<Guid>> InvokeProcessorAsync(
        AuthorizePaymentRequest request,
        string? faultMode,
        int attempt)
    {
        int totalAttempts;
        lock (_gate)
        {
            _attemptCounts.TryGetValue(request.OrderId, out var current);
            totalAttempts = current + 1;
            _attemptCounts[request.OrderId] = totalAttempts;
        }

        return faultMode switch
        {
            PaymentFaultModes.Decline =>
                Task.FromResult<Result<Guid>>(new UnprocessableError(
                    $"Payment processor declined order '{request.OrderId}' (insufficient funds).",
                    ErrorCodes.Payments.Declined)),

            PaymentFaultModes.TransientOnce when attempt == 1 =>
                Task.FromResult<Result<Guid>>(new DependencyError(
                    "Upstream payment processor returned temporary 502 Bad Gateway.",
                    ErrorCodes.Payments.TransientFailure)),

            PaymentFaultModes.TransientAlways =>
                Task.FromResult<Result<Guid>>(new UnavailableError(
                    "Upstream payment processor is unavailable.",
                    ErrorCodes.Payments.TransientFailure)),

            PaymentFaultModes.Timeout =>
                Task.FromResult<Result<Guid>>(new TimeoutError(
                    "Upstream payment processor timed out waiting for authorization.",
                    ErrorCodes.Payments.Timeout)),

            _ => Task.FromResult<Result<Guid>>(Guid.NewGuid())
        };
    }

    public void ResetCircuitBreaker() => _gatewayBreaker.Reset();

    private sealed class PaymentEntry
    {
        public required Guid Id { get; init; }
        public required Guid OrderId { get; init; }
        public required decimal Amount { get; init; }
        public required string Currency { get; init; }
        public PaymentStatus Status { get; set; }
        public string? FailureReason { get; set; }
        public string? FailureCode { get; set; }
        public required DateTimeOffset CreatedAt { get; init; }
        public DateTimeOffset UpdatedAt { get; set; }

        public PaymentResponse ToResponse() => new(
            Id, OrderId, Amount, Currency, Status, FailureReason, FailureCode, CreatedAt, UpdatedAt);
    }
}

public sealed class PaymentsEventWorker(
    PaymentsEngine engine,
    IEventBus eventBus,
    IOutboxStore outboxStore,
    TimeProvider timeProvider,
    ILogger<PaymentsEventWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var sub = eventBus.Subscribe<StockReserved>("payments-service", HandleStockReservedAsync);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown
        }
    }

    public async Task<Result> HandleStockReservedAsync(StockReserved ev, CancellationToken cancellationToken)
    {
        var authRequest = new AuthorizePaymentRequest(ev.OrderId, ev.TotalAmount, ev.Currency, ev.PaymentFaultMode);
        var result = await engine.AuthorizeAsync(authRequest, cancellationToken);
        var now = timeProvider.GetUtcNow();

        if (result is PaymentResponse payment)
        {
            outboxStore.Enqueue(new PaymentAuthorized(
                Guid.NewGuid(),
                now,
                ev.CorrelationId,
                ev.OrderId,
                payment.Id,
                payment.Amount,
                payment.Currency));

            logger.LogInformation("Authorized payment {PaymentId} for order {OrderId} ({Amount} {Currency})",
                payment.Id, ev.OrderId, payment.Amount, payment.Currency);
            return Result.Success;
        }

        var fault = result.Error;
        outboxStore.Enqueue(new PaymentFailed(
            Guid.NewGuid(),
            now,
            ev.CorrelationId,
            ev.OrderId,
            fault.Code.IsEmpty ? ErrorCodes.Payments.Declined.Value : fault.Code.Value,
            fault.Message,
            fault.IsRetryable));

        logger.LogWarning("Payment failed for order {OrderId}: [{Code}] {Message}",
            ev.OrderId, fault.Code, fault.Message);
        return Result.Success;
    }
}
