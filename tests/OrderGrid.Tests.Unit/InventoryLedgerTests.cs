using BetterErrors;
using OrderGrid.Contracts;
using OrderGrid.Inventory.Service;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class InventoryLedgerTests
{
    [Fact]
    public async Task TryReserve_ConcurrentRaceForLastUnit_StrictlyOneWinnerAndZeroOversell()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var ledger = new InventoryLedger(clock, seedDefaults: false);
        Assert.True(ledger.UpdateStock("SKU-LIMITED", new UpdateStockRequest(1, "Limited Edition")).IsSuccess);

        const int contenders = 32;
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = Enumerable.Range(0, contenders).Select(async i =>
        {
            await startGate.Task;
            return ledger.TryReserve(
                Guid.NewGuid(),
                $"corr-{i}",
                [new OrderItemDto("SKU-LIMITED", 1, 100m)]);
        }).ToArray();

        startGate.SetResult();
        var results = await Task.WhenAll(tasks);

        var successes = results.Count(r => r.IsSuccess);
        var failures = results.Count(r => r.IsFailure);

        Assert.Equal(1, successes);
        Assert.Equal(contenders - 1, failures);

        var stock = ledger.GetSku("SKU-LIMITED").GetValue();
        Assert.Equal(0, stock.Available);
        Assert.Equal(1, stock.Reserved);
    }

    [Fact]
    public void TryReserve_MultiSkuAtomic_RollsBackNothingWhenOneSkuIsShort()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var ledger = new InventoryLedger(clock, seedDefaults: false);
        Assert.True(ledger.UpdateStock("SKU-A", new UpdateStockRequest(5, "Item A")).IsSuccess);
        Assert.True(ledger.UpdateStock("SKU-B", new UpdateStockRequest(1, "Item B")).IsSuccess);

        var result = ledger.TryReserve(
            Guid.NewGuid(),
            "corr-atomic",
            [
                new OrderItemDto("SKU-A", 2, 10m),
                new OrderItemDto("SKU-B", 2, 20m)
            ]);

        Assert.True(result.IsFailure);
        Assert.Equal(ErrorCodes.Inventory.InsufficientStock, result.Error.Code);

        // SKU-A must remain completely untouched.
        Assert.Equal(5, ledger.GetSku("SKU-A").GetValue().Available);
        Assert.Equal(0, ledger.GetSku("SKU-A").GetValue().Reserved);
    }

    [Fact]
    public void SweepExpiredReservations_ReleasesStaleHoldAndPreservesCommittedHold()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero));
        var options = new ReservationOptions(HoldTtl: TimeSpan.FromMinutes(2));
        var ledger = new InventoryLedger(clock, options, seedDefaults: false);
        Assert.True(ledger.UpdateStock("SKU-X", new UpdateStockRequest(10, "Widget X")).IsSuccess);

        var staleOrderId = Guid.NewGuid();
        var committedOrderId = Guid.NewGuid();

        Assert.True(ledger.TryReserve(staleOrderId, "corr-stale", [new OrderItemDto("SKU-X", 3, 25m)]).IsSuccess);
        Assert.True(ledger.TryReserve(committedOrderId, "corr-commit", [new OrderItemDto("SKU-X", 2, 25m)]).IsSuccess);
        Assert.True(ledger.CommitReservation(committedOrderId).IsSuccess);

        Assert.Equal(5, ledger.GetSku("SKU-X").GetValue().Available);
        Assert.Equal(3, ledger.GetSku("SKU-X").GetValue().Reserved);

        // Advance past TTL.
        clock.Advance(TimeSpan.FromMinutes(3));
        var expired = ledger.SweepExpiredReservations();

        Assert.Single(expired);
        Assert.Equal(staleOrderId, expired[0].OrderId);
        Assert.Equal(3, expired[0].UnitsReleased);

        var after = ledger.GetSku("SKU-X").GetValue();
        Assert.Equal(8, after.Available);
        Assert.Equal(0, after.Reserved);
    }

    [Fact]
    public void UpdateStock_WrongExpectedVersion_ReturnsConflictError()
    {
        var ledger = new InventoryLedger(seedDefaults: false);
        Assert.True(ledger.UpdateStock("SKU-V", new UpdateStockRequest(5, "Versioned")).IsSuccess);

        var conflict = ledger.UpdateStock("SKU-V", new UpdateStockRequest(10, ExpectedVersion: 99));

        Assert.True(conflict.IsFailure);
        Assert.IsType<ConflictError>(conflict.Error);
        Assert.Equal(ErrorCodes.Inventory.ConcurrencyConflict, conflict.Error.Code);
    }
}
