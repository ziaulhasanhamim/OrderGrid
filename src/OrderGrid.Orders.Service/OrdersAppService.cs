using System.Diagnostics;
using BetterErrors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service.Search;

namespace OrderGrid.Orders.Service;

public interface IOrderRepository
{
    void Save(OrderAggregate order);
    Result<OrderAggregate> GetById(Guid id);
    PagedResponse<OrderResponse> List(int page, int pageSize, OrderStatus? statusFilter = null);
}

public sealed class InMemoryOrderRepository : IOrderRepository
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, OrderAggregate> _orders = [];

    public void Save(OrderAggregate order)
    {
        lock (_gate)
        {
            _orders[order.Id] = order;
        }
    }

    public Result<OrderAggregate> GetById(Guid id)
    {
        lock (_gate)
        {
            return _orders.TryGetValue(id, out var order)
                ? order
                : Fault.NotFoundFor("Order", id).WithCode(ErrorCodes.Orders.NotFound);
        }
    }

    public PagedResponse<OrderResponse> List(int page, int pageSize, OrderStatus? statusFilter = null)
    {
        var safePage = Math.Max(1, page);
        var safePageSize = Math.Clamp(pageSize, 1, 100);

        lock (_gate)
        {
            var query = _orders.Values.AsEnumerable();
            if (statusFilter.HasValue)
            {
                query = query.Where(o => o.Status == statusFilter.Value);
            }

            var ordered = query.OrderByDescending(o => o.CreatedAt).ThenBy(o => o.Id).ToList();
            var totalCount = ordered.Count;
            var items = ordered
                .Skip((safePage - 1) * safePageSize)
                .Take(safePageSize)
                .Select(o => o.ToResponse())
                .ToList();

            var hasNext = (safePage * safePageSize) < totalCount;
            var nextCursor = hasNext ? $"{safePage + 1}:{safePageSize}" : null;

            return new PagedResponse<OrderResponse>(items, safePage, safePageSize, totalCount, hasNext, nextCursor);
        }
    }
}

/// <summary>
/// Application service &amp; saga orchestrator for OrderGrid.Orders.Service.
/// </summary>
public sealed class OrdersAppService(
    IOrderRepository repository,
    IOutboxStore outboxStore,
    TimeProvider timeProvider,
    ILogger<OrdersAppService> logger,
    IOrderSearchIndexer? searchQueue = null)
{
    private readonly Lock _mutationGate = new();

    public Result<OrderResponse> CreateOrder(CreateOrderRequest request, string correlationId)
    {
        using var activity = OrderGridDiagnostics.ActivitySource.StartActivity("orders.create", ActivityKind.Internal);
        activity?.SetTag("ordergrid.correlation_id", correlationId);

        var created = OrderAggregate.Create(request, correlationId, timeProvider);
        if (created.TryGetError(out var validationFault))
        {
            return validationFault;
        }

        var order = created.GetValue();
        lock (_mutationGate)
        {
            repository.Save(order);
            outboxStore.Enqueue(new OrderPlaced(
                Guid.NewGuid(),
                timeProvider.GetUtcNow(),
                correlationId,
                order.Id,
                order.CustomerId,
                order.Items,
                order.TotalAmount,
                order.Currency,
                order.PaymentFaultMode));
        }

        var response = order.ToResponse();
        EnqueueSearchProjection(response);

        OrderGridDiagnostics.OrdersPlaced.Add(1);
        logger.LogInformation("Order {OrderId} created for customer {CustomerId} ({Total} {Currency})",
            order.Id, order.CustomerId, order.TotalAmount, order.Currency);

        return response;
    }

    public Result<OrderResponse> GetOrder(Guid id)
        => repository.GetById(id).Map(o => o.ToResponse());

    public PagedResponse<OrderResponse> ListOrders(int page, int pageSize, OrderStatus? statusFilter = null)
        => repository.List(page, pageSize, statusFilter);

    public Result<OrderResponse> CancelOrder(Guid id, CancelOrderRequest request, string correlationId)
    {
        lock (_mutationGate)
        {
            var found = repository.GetById(id);
            if (found.TryGetError(out var notFound))
            {
                return notFound;
            }

            var order = found.GetValue();
            var now = timeProvider.GetUtcNow();
            var cancelled = order.Cancel(request.Reason, ErrorCodes.Orders.AlreadyCancelled.Value, request.ExpectedVersion, now);
            if (cancelled.TryGetError(out var conflict))
            {
                return conflict;
            }

            outboxStore.Enqueue(new OrderCancelled(
                Guid.NewGuid(),
                now,
                correlationId,
                order.Id,
                order.CustomerId,
                order.FailureReason ?? request.Reason,
                null));

            var response = order.ToResponse();
            EnqueueSearchProjection(response);
            OrderGridDiagnostics.OrdersCancelled.Add(1);
            return response;
        }
    }

    public Task<Result> HandleStockReservedAsync(StockReserved ev, CancellationToken cancellationToken)
    {
        lock (_mutationGate)
        {
            var found = repository.GetById(ev.OrderId);
            if (found.TryGetError(out var notFound))
            {
                return Task.FromResult<Result>(notFound);
            }

            var order = found.GetValue();
            if (order.Status is OrderStatus.Cancelled or OrderStatus.Confirmed or OrderStatus.Failed)
            {
                return Task.FromResult(Result.Success);
            }

            var result = order.MarkStockReserved(ev.ReservationId, timeProvider.GetUtcNow());
            if (result.IsSuccess)
            {
                EnqueueSearchProjection(order.ToResponse());
            }

            return Task.FromResult(result);
        }
    }

    public Task<Result> HandleStockRejectedAsync(StockRejected ev, CancellationToken cancellationToken)
    {
        lock (_mutationGate)
        {
            var found = repository.GetById(ev.OrderId);
            if (found.TryGetError(out var notFound))
            {
                return Task.FromResult<Result>(notFound);
            }

            var order = found.GetValue();
            if (order.Status == OrderStatus.Cancelled)
            {
                return Task.FromResult(Result.Success);
            }

            var now = timeProvider.GetUtcNow();
            var cancelled = order.Cancel(ev.Reason, ev.ErrorCode, expectedVersion: null, now);
            if (cancelled.IsFailure)
            {
                return Task.FromResult(cancelled);
            }

            outboxStore.Enqueue(new OrderCancelled(
                Guid.NewGuid(),
                now,
                ev.CorrelationId,
                order.Id,
                order.CustomerId,
                ev.Reason,
                ev.ErrorCode));

            EnqueueSearchProjection(order.ToResponse());
            OrderGridDiagnostics.OrdersCancelled.Add(1);
            return Task.FromResult(Result.Success);
        }
    }

    public Task<Result> HandlePaymentAuthorizedAsync(PaymentAuthorized ev, CancellationToken cancellationToken)
    {
        lock (_mutationGate)
        {
            var found = repository.GetById(ev.OrderId);
            if (found.TryGetError(out var notFound))
            {
                return Task.FromResult<Result>(notFound);
            }

            var order = found.GetValue();
            if (order.Status == OrderStatus.Confirmed)
            {
                return Task.FromResult(Result.Success);
            }

            var now = timeProvider.GetUtcNow();
            var confirmed = order.MarkConfirmed(ev.PaymentId, now);
            if (confirmed.IsFailure)
            {
                return Task.FromResult(confirmed);
            }

            outboxStore.Enqueue(new OrderConfirmed(
                Guid.NewGuid(),
                now,
                ev.CorrelationId,
                order.Id,
                order.CustomerId,
                ev.PaymentId,
                order.TotalAmount,
                order.Currency));

            EnqueueSearchProjection(order.ToResponse());
            OrderGridDiagnostics.OrdersConfirmed.Add(1);
            logger.LogInformation("Order {OrderId} confirmed (payment {PaymentId})", order.Id, ev.PaymentId);
            return Task.FromResult(Result.Success);
        }
    }

    public Task<Result> HandlePaymentFailedAsync(PaymentFailed ev, CancellationToken cancellationToken)
    {
        lock (_mutationGate)
        {
            var found = repository.GetById(ev.OrderId);
            if (found.TryGetError(out var notFound))
            {
                return Task.FromResult<Result>(notFound);
            }

            var order = found.GetValue();
            if (order.Status == OrderStatus.Cancelled)
            {
                return Task.FromResult(Result.Success);
            }

            var now = timeProvider.GetUtcNow();
            var cancelled = order.Cancel(ev.Reason, ev.ErrorCode, expectedVersion: null, now);
            if (cancelled.IsFailure)
            {
                return Task.FromResult(cancelled);
            }

            outboxStore.Enqueue(new OrderCancelled(
                Guid.NewGuid(),
                now,
                ev.CorrelationId,
                order.Id,
                order.CustomerId,
                ev.Reason,
                ev.ErrorCode));

            EnqueueSearchProjection(order.ToResponse());
            OrderGridDiagnostics.OrdersCancelled.Add(1);
            logger.LogWarning("Order {OrderId} cancelled after payment failure [{Code}]: {Reason}",
                order.Id, ev.ErrorCode, ev.Reason);
            return Task.FromResult(Result.Success);
        }
    }

    private void EnqueueSearchProjection(OrderResponse response)
        => searchQueue?.TryEnqueue(OrderSearchDocument.FromOrderResponse(response));
}

public sealed class OrdersSagaWorker(
    IEventBus eventBus,
    OrdersAppService ordersService) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var s1 = eventBus.Subscribe<StockReserved>("orders-saga", ordersService.HandleStockReservedAsync);
        using var s2 = eventBus.Subscribe<StockRejected>("orders-saga", ordersService.HandleStockRejectedAsync);
        using var s3 = eventBus.Subscribe<PaymentAuthorized>("orders-saga", ordersService.HandlePaymentAuthorizedAsync);
        using var s4 = eventBus.Subscribe<PaymentFailed>("orders-saga", ordersService.HandlePaymentFailedAsync);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown
        }
    }
}
