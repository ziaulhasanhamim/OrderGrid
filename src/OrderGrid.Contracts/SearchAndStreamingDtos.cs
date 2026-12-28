namespace OrderGrid.Contracts;

/// <summary>
/// Denormalized search projection of an order indexed asynchronously by the search worker.
/// </summary>
public sealed record OrderSearchDocument(
    Guid Id,
    string OrderNumber,
    string CustomerId,
    OrderStatus Status,
    IReadOnlyList<string> Skus,
    IReadOnlyList<string> ItemNames,
    decimal TotalAmount,
    string Currency,
    int Version,
    Guid? ReservationId,
    Guid? PaymentId,
    string? FailureReason,
    string? FailureCode,
    string CorrelationId,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt)
{
    public static OrderSearchDocument FromOrderResponse(OrderResponse order) => new(
        order.Id,
        FormatOrderNumber(order.Id),
        order.CustomerId,
        order.Status,
        order.Items.Select(i => i.Sku).Distinct(StringComparer.OrdinalIgnoreCase).ToArray(),
        order.Items
            .Select(i => string.IsNullOrWhiteSpace(i.Name) ? HumanizeSku(i.Sku) : i.Name.Trim())
            .Where(n => n.Length > 0)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray(),
        order.TotalAmount,
        order.Currency,
        order.Version,
        order.ReservationId,
        order.PaymentId,
        order.FailureReason,
        order.FailureCode,
        order.CorrelationId,
        order.CreatedAt,
        order.UpdatedAt);

    public static string FormatOrderNumber(Guid orderId)
        => $"ORD-{orderId.ToString("N")[..8].ToUpperInvariant()}";

    private static string HumanizeSku(string sku)
    {
        if (string.IsNullOrWhiteSpace(sku))
        {
            return string.Empty;
        }

        var trimmed = sku.StartsWith("SKU-", StringComparison.OrdinalIgnoreCase)
            ? sku[4..]
            : sku;

        return trimmed.Replace('-', ' ').Replace('_', ' ').Trim();
    }
}

public sealed record OrderSearchQuery(
    string? Query = null,
    OrderStatus? Status = null,
    string? CustomerId = null,
    decimal? MinTotal = null,
    decimal? MaxTotal = null,
    DateTimeOffset? FromDate = null,
    DateTimeOffset? ToDate = null,
    string SortBy = "updatedAt",
    bool SortDescending = true,
    int Page = 1,
    int PageSize = 20);

public sealed record OrderSearchHit(
    OrderSearchDocument Document,
    double Score,
    IReadOnlyDictionary<string, IReadOnlyList<string>>? Highlights = null);

public sealed record OrderSearchResult(
    IReadOnlyList<OrderSearchHit> Items,
    long TotalCount,
    int Page,
    int PageSize,
    bool HasNextPage,
    long TookMs,
    string Provider);

public sealed record OrderSearchIndexStats(
    long EnqueuedCount,
    long IndexedCount,
    long FailedBatchCount,
    long DroppedCount,
    int PendingApprox);

public sealed record StreamEventEnvelope(
    Guid Id,
    string EventType,
    string CorrelationId,
    DateTimeOffset OccurredAt,
    string DataJson);

public sealed record EventStreamMetrics(
    int ActiveSubscribers,
    long PublishedCount,
    long DeliveredCount,
    long DroppedCount);
