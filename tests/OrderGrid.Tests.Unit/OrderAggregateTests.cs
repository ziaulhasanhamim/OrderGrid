using BetterErrors;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class OrderAggregateTests
{
    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero));

    [Fact]
    public void Create_ValidRequest_StartsInAwaitingStockWithComputedTotal()
    {
        var req = new CreateOrderRequest(
            "cust-42",
            [
                new OrderItemDto("sku-laptop-pro", 1, 2400.00m),
                new OrderItemDto("sku-keyboard-mx", 2, 150.00m)
            ],
            "usd");

        var result = OrderAggregate.Create(req, "corr-1", _clock);

        Assert.True(result.IsSuccess);
        var order = result.GetValue();
        Assert.Equal(OrderStatus.AwaitingStock, order.Status);
        Assert.Equal(2700.00m, order.TotalAmount);
        Assert.Equal("USD", order.Currency);
        Assert.Equal(1, order.Version);
        Assert.Equal("SKU-LAPTOP-PRO", order.Items[0].Sku);
    }

    [Fact]
    public void Create_InvalidFields_ReturnsValidationErrorWithAllFieldEntries()
    {
        var req = new CreateOrderRequest(
            "",
            [new OrderItemDto("", 0, -10m)],
            "US");

        var result = OrderAggregate.Create(req, "corr-2", _clock);

        Assert.True(result.IsFailure);
        var validation = Assert.IsType<ValidationError>(result.Error);
        Assert.Equal(5, validation.Errors.Length);
        Assert.Equal(ErrorCodes.Orders.ValidationFailed, validation.Code);
    }

    [Fact]
    public void StateMachine_HappyPath_IncrementsVersionAtEachTransition()
    {
        var order = OrderAggregate.Create(
            new CreateOrderRequest("cust-1", [new OrderItemDto("SKU-1", 1, 50m)]),
            "corr-3",
            _clock).GetValue();

        var reservationId = Guid.NewGuid();
        var paymentId = Guid.NewGuid();

        Assert.True(order.MarkStockReserved(reservationId, _clock.GetUtcNow()).IsSuccess);
        Assert.Equal(OrderStatus.AwaitingPayment, order.Status);
        Assert.Equal(2, order.Version);

        Assert.True(order.MarkConfirmed(paymentId, _clock.GetUtcNow()).IsSuccess);
        Assert.Equal(OrderStatus.Confirmed, order.Status);
        Assert.Equal(3, order.Version);
    }

    [Fact]
    public void StateMachine_ConfirmWithoutStockReservation_ReturnsConflictError()
    {
        var order = OrderAggregate.Create(
            new CreateOrderRequest("cust-1", [new OrderItemDto("SKU-1", 1, 50m)]),
            "corr-4",
            _clock).GetValue();

        var result = order.MarkConfirmed(Guid.NewGuid(), _clock.GetUtcNow());

        Assert.True(result.IsFailure);
        var conflict = Assert.IsType<ConflictError>(result.Error);
        Assert.Equal(ErrorCodes.Orders.InvalidTransition, conflict.Code);
    }

    [Fact]
    public void Cancel_StaleExpectedVersion_ReturnsConcurrencyConflict()
    {
        var order = OrderAggregate.Create(
            new CreateOrderRequest("cust-1", [new OrderItemDto("SKU-1", 1, 50m)]),
            "corr-5",
            _clock).GetValue();

        Assert.True(order.MarkStockReserved(Guid.NewGuid(), _clock.GetUtcNow()).IsSuccess);

        var cancel = order.Cancel("Customer changed mind", null, expectedVersion: 1, _clock.GetUtcNow());

        Assert.True(cancel.IsFailure);
        var conflict = Assert.IsType<ConflictError>(cancel.Error);
        Assert.Equal(ErrorCodes.Orders.ConcurrencyConflict, conflict.Code);
        Assert.Equal(OrderStatus.AwaitingPayment, order.Status);
    }

    [Fact]
    public void Cancel_AlreadyConfirmedOrder_IsRejected()
    {
        var order = OrderAggregate.Create(
            new CreateOrderRequest("cust-1", [new OrderItemDto("SKU-1", 1, 50m)]),
            "corr-6",
            _clock).GetValue();

        Assert.True(order.MarkStockReserved(Guid.NewGuid(), _clock.GetUtcNow()).IsSuccess);
        Assert.True(order.MarkConfirmed(Guid.NewGuid(), _clock.GetUtcNow()).IsSuccess);

        var cancel = order.Cancel("Too late", null, expectedVersion: 3, _clock.GetUtcNow());

        Assert.True(cancel.IsFailure);
        Assert.IsType<ConflictError>(cancel.Error);
        Assert.Equal(OrderStatus.Confirmed, order.Status);
    }
}
