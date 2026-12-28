using BetterErrors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Inventory.Service;

public sealed class InventoryEventWorker(
    InventoryLedger ledger,
    IEventBus eventBus,
    IOutboxStore outboxStore,
    TimeProvider timeProvider,
    ILogger<InventoryEventWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var s1 = eventBus.Subscribe<OrderPlaced>("inventory-service", HandleOrderPlacedAsync);
        using var s2 = eventBus.Subscribe<OrderConfirmed>("inventory-service", HandleOrderConfirmedAsync);
        using var s3 = eventBus.Subscribe<OrderCancelled>("inventory-service", HandleOrderCancelledAsync);
        using var s4 = eventBus.Subscribe<PaymentFailed>("inventory-service", HandlePaymentFailedAsync);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown
        }
    }

    public Task<Result> HandleOrderPlacedAsync(OrderPlaced ev, CancellationToken cancellationToken)
    {
        var result = ledger.TryReserve(ev.OrderId, ev.CorrelationId, ev.Items);
        var now = timeProvider.GetUtcNow();

        if (result is ReservationRecord reservation)
        {
            outboxStore.Enqueue(new StockReserved(
                Guid.NewGuid(),
                now,
                ev.CorrelationId,
                ev.OrderId,
                reservation.ReservationId,
                reservation.ExpiresAt,
                reservation.Items,
                ev.TotalAmount,
                ev.Currency,
                ev.PaymentFaultMode));

            logger.LogInformation("Reserved stock for order {OrderId} (reservation {ReservationId})",
                ev.OrderId, reservation.ReservationId);
            return Task.FromResult(Result.Success);
        }

        var fault = result.Error;
        var unavailableSkus = fault is AggregateError agg
            ? agg.Errors.Select(e => e.Code.Value).ToArray()
            : ev.Items.Select(i => i.Sku).Distinct(StringComparer.OrdinalIgnoreCase).ToArray();

        outboxStore.Enqueue(new StockRejected(
            Guid.NewGuid(),
            now,
            ev.CorrelationId,
            ev.OrderId,
            fault.Code.IsEmpty ? ErrorCodes.Inventory.InsufficientStock.Value : fault.Code.Value,
            fault.Message,
            unavailableSkus));

        logger.LogWarning("Rejected stock for order {OrderId}: [{Code}] {Message}",
            ev.OrderId, fault.Code, fault.Message);
        return Task.FromResult(Result.Success);
    }

    public Task<Result> HandleOrderConfirmedAsync(OrderConfirmed ev, CancellationToken cancellationToken)
    {
        _ = ledger.CommitReservation(ev.OrderId);
        return Task.FromResult(Result.Success);
    }

    public Task<Result> HandleOrderCancelledAsync(OrderCancelled ev, CancellationToken cancellationToken)
    {
        ReleaseAndEmit(ev.OrderId, ev.CorrelationId, ev.Reason);
        return Task.FromResult(Result.Success);
    }

    public Task<Result> HandlePaymentFailedAsync(PaymentFailed ev, CancellationToken cancellationToken)
    {
        ReleaseAndEmit(ev.OrderId, ev.CorrelationId, $"Payment failed: {ev.Reason}");
        return Task.FromResult(Result.Success);
    }

    private void ReleaseAndEmit(Guid orderId, string correlationId, string reason)
    {
        var released = ledger.ReleaseReservation(orderId, reason);
        if (released is int units && units > 0)
        {
            outboxStore.Enqueue(new StockReleased(
                Guid.NewGuid(),
                timeProvider.GetUtcNow(),
                correlationId,
                orderId,
                reason,
                units));
            logger.LogInformation("Released {Units} reserved unit(s) for order {OrderId}: {Reason}",
                units, orderId, reason);
        }
    }
}

public sealed class ReservationExpiryWorker(
    InventoryLedger ledger,
    IOutboxStore outboxStore,
    ReservationOptions options,
    TimeProvider timeProvider,
    ILogger<ReservationExpiryWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var expired = ledger.SweepExpiredReservations();
                foreach (var (orderId, correlationId, unitsReleased) in expired)
                {
                    outboxStore.Enqueue(new StockReleased(
                        Guid.NewGuid(),
                        timeProvider.GetUtcNow(),
                        correlationId,
                        orderId,
                        "Reservation TTL expired",
                        unitsReleased));

                    logger.LogInformation(
                        "Expired stale reservation for order {OrderId}; returned {Units} unit(s) to stock",
                        orderId, unitsReleased);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogError(ex, "Error sweeping expired stock reservations.");
            }

            await Task.Delay(options.EffectiveSweepInterval, stoppingToken);
        }
    }
}
