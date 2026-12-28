using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using OrderGrid.Inventory.Service;
using OrderGrid.Notifications.Worker;
using OrderGrid.Orders.Service;
using OrderGrid.Payments.Service;
using Xunit;

namespace OrderGrid.Tests.Integration;

public sealed class SagaEndToEndTests : IAsyncDisposable
{
    private readonly IHost _host;
    private readonly OrdersAppService _orders;
    private readonly InventoryLedger _inventory;
    private readonly PaymentsEngine _payments;
    private readonly NotificationDispatcher _notifications;
    private readonly IDeadLetterQueue _dlq;
    private readonly IEventBus _eventBus;

    public SagaEndToEndTests()
    {
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder();
        builder.Services.AddOrderGridBuildingBlocks(
            outboxOptions: new OutboxOptions(BatchSize: 50, MaxAttempts: 3, PollInterval: TimeSpan.FromMilliseconds(10), BaseRetryDelay: TimeSpan.FromMilliseconds(10)),
            eventBusOptions: new EventBusOptions(DefaultMaxAttempts: 3, DefaultBaseRetryDelay: TimeSpan.FromMilliseconds(10)));
        builder.Services.AddOrdersService();
        builder.Services.AddInventoryService(new ReservationOptions(HoldTtl: TimeSpan.FromMinutes(5), SweepInterval: TimeSpan.FromSeconds(10)));
        builder.Services.AddPaymentsService();
        builder.Services.AddNotificationsWorker();

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        _orders = _host.Services.GetRequiredService<OrdersAppService>();
        _inventory = _host.Services.GetRequiredService<InventoryLedger>();
        _payments = _host.Services.GetRequiredService<PaymentsEngine>();
        _notifications = _host.Services.GetRequiredService<NotificationDispatcher>();
        _dlq = _host.Services.GetRequiredService<IDeadLetterQueue>();
        _eventBus = _host.Services.GetRequiredService<IEventBus>();
    }

    [Fact]
    public async Task HappyPath_OrderPlaced_ReservesStock_AuthorizesPayment_ConfirmsOrder_AndSendsNotification()
    {
        var before = _inventory.GetSku("SKU-LAPTOP-PRO").GetValue();

        var created = _orders.CreateOrder(
            new CreateOrderRequest("alice@example.com", [new OrderItemDto("SKU-LAPTOP-PRO", 2, 1999.00m)]),
            "corr-happy");

        Assert.True(created.IsSuccess);
        var orderId = created.GetValue().Id;

        var final = await WaitUntilAsync(
            () => _orders.GetOrder(orderId).GetValue(),
            o => o.Status == OrderStatus.Confirmed);

        Assert.Equal(OrderStatus.Confirmed, final.Status);
        Assert.NotNull(final.ReservationId);
        Assert.NotNull(final.PaymentId);

        var payment = _payments.GetByOrderId(orderId);
        Assert.True(payment.IsSuccess);
        Assert.Equal(PaymentStatus.Authorized, payment.GetValue().Status);

        var after = _inventory.GetSku("SKU-LAPTOP-PRO").GetValue();
        Assert.Equal(before.Available - 2, after.Available);

        var sent = await WaitUntilAsync(
            () => _notifications.ListByOrder(orderId),
            list => list.Any(n => n.Template == "order-confirmed" && n.Status == "Sent"));
        Assert.Contains(sent, n => n.Template == "order-confirmed" && n.Status == "Sent");
    }

    [Fact]
    public async Task OutOfStock_RejectsReservation_AndCancelsOrder()
    {
        var created = _orders.CreateOrder(
            new CreateOrderRequest("bob@example.com", [new OrderItemDto("SKU-MONITOR-4K", 9999, 500.00m)]),
            "corr-oos");

        Assert.True(created.IsSuccess);
        var orderId = created.GetValue().Id;

        var final = await WaitUntilAsync(
            () => _orders.GetOrder(orderId).GetValue(),
            o => o.Status == OrderStatus.Cancelled);

        Assert.Equal(OrderStatus.Cancelled, final.Status);
        Assert.Equal(ErrorCodes.Inventory.InsufficientStock.Value, final.FailureCode);
    }

    [Fact]
    public async Task PaymentFailure_CompensatesSaga_ReleasesReservedStock_AndCancelsOrder()
    {
        var sku = "SKU-HEADSET-ANC";
        var before = _inventory.GetSku(sku).GetValue();

        var created = _orders.CreateOrder(
            new CreateOrderRequest(
                "carol@example.com",
                [new OrderItemDto(sku, 3, 250.00m)],
                PaymentFaultMode: PaymentFaultModes.Decline),
            "corr-comp");

        Assert.True(created.IsSuccess);
        var orderId = created.GetValue().Id;

        var final = await WaitUntilAsync(
            () => _orders.GetOrder(orderId).GetValue(),
            o => o.Status == OrderStatus.Cancelled);

        Assert.Equal(OrderStatus.Cancelled, final.Status);
        Assert.Equal(ErrorCodes.Payments.Declined.Value, final.FailureCode);

        // Compensation: all 3 reserved units must return to Available.
        var restored = await WaitUntilAsync(
            () => _inventory.GetSku(sku).GetValue(),
            s => s.Available == before.Available && s.Reserved == before.Reserved);

        Assert.Equal(before.Available, restored.Available);
        Assert.Equal(before.Reserved, restored.Reserved);
    }

    [Fact]
    public async Task TransientPaymentFailure_RetriesAndConfirmsOrder()
    {
        var created = _orders.CreateOrder(
            new CreateOrderRequest(
                "dave@example.com",
                [new OrderItemDto("SKU-DOCK-TB4", 1, 299.00m)],
                PaymentFaultMode: PaymentFaultModes.TransientOnce),
            "corr-retry");

        Assert.True(created.IsSuccess);
        var orderId = created.GetValue().Id;

        var final = await WaitUntilAsync(
            () => _orders.GetOrder(orderId).GetValue(),
            o => o.Status == OrderStatus.Confirmed);

        Assert.Equal(OrderStatus.Confirmed, final.Status);
        Assert.NotNull(final.PaymentId);
    }

    [Fact]
    public async Task PoisonNotification_LandsInDeadLetterQueue_AndReplaysCleanlyAfterFix()
    {
        var orderId = Guid.NewGuid();
        _notifications.MarkOrderAsPoison(orderId);

        var poisonEvent = new NotificationQueued(
            Guid.NewGuid(),
            DateTimeOffset.UtcNow,
            "corr-dlq",
            Guid.NewGuid(),
            orderId,
            "email",
            "order-confirmed",
            "eve@example.com");

        Assert.True((await _eventBus.PublishAsync(poisonEvent)).IsSuccess);

        var dlqItem = await WaitUntilAsync(
            () => _dlq.List(includeReplayed: false).FirstOrDefault(m => m.CorrelationId == "corr-dlq"),
            m => m is not null);

        Assert.NotNull(dlqItem);
        Assert.Equal("notifications-worker", dlqItem!.ConsumerGroup);
        Assert.Equal(ErrorCodes.Notifications.DeliveryFailed.Value, dlqItem.ErrorCode);

        // Fix poison condition and replay from DLQ.
        _notifications.ClearPoisonOrder(orderId);
        var replay = await _eventBus.ReplayDeadLetterAsync(dlqItem.Id);
        Assert.True(replay.IsSuccess);

        var delivered = await WaitUntilAsync(
            () => _notifications.ListByOrder(orderId),
            list => list.Any(n => n.Status == "Sent"));

        Assert.Contains(delivered, n => n.Status == "Sent");
        Assert.True(_dlq.GetById(dlqItem.Id).GetValue().Replayed);
    }

    private static async Task<T> WaitUntilAsync<T>(
        Func<T> read,
        Func<T, bool> predicate,
        int timeoutMs = 5000)
    {
        var deadline = DateTimeOffset.UtcNow.AddMilliseconds(timeoutMs);
        T value = read();
        while (!predicate(value) && DateTimeOffset.UtcNow < deadline)
        {
            await Task.Delay(25);
            value = read();
        }

        Assert.True(predicate(value), $"Condition was not met within {timeoutMs}ms. Last value: {value}");
        return value;
    }

    public async ValueTask DisposeAsync()
    {
        await _host.StopAsync();
        _host.Dispose();
    }
}
