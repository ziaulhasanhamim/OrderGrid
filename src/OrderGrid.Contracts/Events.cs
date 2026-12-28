namespace OrderGrid.Contracts;

/// <summary>
/// Common contract for all versioned integration events moving over the event bus.
/// </summary>
public interface IIntegrationEvent
{
    Guid EventId { get; }
    string EventType { get; }
    int SchemaVersion { get; }
    DateTimeOffset OccurredAt { get; }
    string CorrelationId { get; }
}

public sealed record OrderItemDto(
    string Sku,
    int Quantity,
    decimal UnitPrice,
    string? Name = null);

public sealed record OrderPlaced(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string CustomerId,
    IReadOnlyList<OrderItemDto> Items,
    decimal TotalAmount,
    string Currency,
    string? PaymentFaultMode = null) : IIntegrationEvent
{
    public const string TypeName = "orders.placed.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record StockReserved(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    Guid ReservationId,
    DateTimeOffset ExpiresAt,
    IReadOnlyList<OrderItemDto> Items,
    decimal TotalAmount,
    string Currency,
    string? PaymentFaultMode = null) : IIntegrationEvent
{
    public const string TypeName = "inventory.stock_reserved.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record StockRejected(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string ErrorCode,
    string Reason,
    IReadOnlyList<string> UnavailableSkus) : IIntegrationEvent
{
    public const string TypeName = "inventory.stock_rejected.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record StockReleased(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string Reason,
    int ItemsReleased) : IIntegrationEvent
{
    public const string TypeName = "inventory.stock_released.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record PaymentAuthorized(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    Guid PaymentId,
    decimal Amount,
    string Currency) : IIntegrationEvent
{
    public const string TypeName = "payments.authorized.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record PaymentFailed(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string ErrorCode,
    string Reason,
    bool IsRetryable) : IIntegrationEvent
{
    public const string TypeName = "payments.failed.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record OrderConfirmed(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string CustomerId,
    Guid PaymentId,
    decimal TotalAmount,
    string Currency) : IIntegrationEvent
{
    public const string TypeName = "orders.confirmed.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record OrderCancelled(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid OrderId,
    string CustomerId,
    string Reason,
    string? ErrorCode) : IIntegrationEvent
{
    public const string TypeName = "orders.cancelled.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}

public sealed record NotificationQueued(
    Guid EventId,
    DateTimeOffset OccurredAt,
    string CorrelationId,
    Guid NotificationId,
    Guid OrderId,
    string Channel,
    string Template,
    string Recipient) : IIntegrationEvent
{
    public const string TypeName = "notifications.queued.v1";
    public string EventType => TypeName;
    public int SchemaVersion => 1;
}
