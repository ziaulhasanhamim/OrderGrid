using System.Text.Json.Serialization;

namespace OrderGrid.Contracts;

[JsonConverter(typeof(JsonStringEnumConverter<OrderStatus>))]
public enum OrderStatus
{
    Pending = 0,
    AwaitingStock = 1,
    AwaitingPayment = 2,
    Confirmed = 3,
    Cancelled = 4,
    Failed = 5
}

[JsonConverter(typeof(JsonStringEnumConverter<PaymentStatus>))]
public enum PaymentStatus
{
    Pending = 0,
    Authorized = 1,
    Declined = 2,
    Refunded = 3
}

public sealed record CreateOrderRequest(
    string CustomerId,
    IReadOnlyList<OrderItemDto> Items,
    string Currency = "USD",
    string? PaymentFaultMode = null);

public sealed record CancelOrderRequest(
    string Reason,
    int? ExpectedVersion = null);

public sealed record OrderResponse(
    Guid Id,
    string CustomerId,
    OrderStatus Status,
    IReadOnlyList<OrderItemDto> Items,
    decimal TotalAmount,
    string Currency,
    int Version,
    Guid? ReservationId,
    Guid? PaymentId,
    string? FailureReason,
    string? FailureCode,
    string CorrelationId,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

public sealed record PagedResponse<T>(
    IReadOnlyList<T> Items,
    int Page,
    int PageSize,
    int TotalCount,
    bool HasNextPage,
    string? NextCursor);

public sealed record InventoryItemResponse(
    string Sku,
    string Name,
    int Available,
    int Reserved,
    int Version,
    DateTimeOffset UpdatedAt);

public sealed record UpdateStockRequest(
    int AvailableQuantity,
    string? Name = null,
    int? ExpectedVersion = null);

public sealed record ReleaseReservationRequest(
    string Reason = "Manual release");

public sealed record AuthorizePaymentRequest(
    Guid OrderId,
    decimal Amount,
    string Currency = "USD",
    string? FaultMode = null);

public sealed record RefundPaymentRequest(
    string Reason = "Order cancelled");

public sealed record PaymentResponse(
    Guid Id,
    Guid OrderId,
    decimal Amount,
    string Currency,
    PaymentStatus Status,
    string? FailureReason,
    string? FailureCode,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

public sealed record NotificationRecordResponse(
    Guid Id,
    Guid OrderId,
    string Channel,
    string Template,
    string Recipient,
    string Status,
    int Attempts,
    string? LastError,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt);

public sealed record DeadLetterSummary(
    Guid Id,
    string EventType,
    string ConsumerGroup,
    string CorrelationId,
    int Attempts,
    string ErrorCode,
    string ErrorMessage,
    DateTimeOffset FailedAt,
    bool Replayed);

public sealed record OutboxSnapshot(
    int PendingCount,
    int PublishedCount,
    int DeadLetteredCount);

public sealed record ServiceHealthSnapshot(
    string Service,
    string Status,
    DateTimeOffset CheckedAt,
    string? Detail = null);

public sealed record SystemOverviewResponse(
    string Environment,
    DateTimeOffset Timestamp,
    OutboxSnapshot Outbox,
    int DeadLetterCount,
    IReadOnlyList<ServiceHealthSnapshot> Services);
