using BetterErrors;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service.Search;

public interface IOrderSearchIndex
{
    string ProviderName { get; }
    Task<Result> EnsureIndexAsync(CancellationToken cancellationToken = default);
    Task<Result<int>> IndexBatchAsync(IReadOnlyList<OrderSearchDocument> documents, CancellationToken cancellationToken = default);
    Task<Result<OrderSearchResult>> SearchAsync(OrderSearchQuery query, CancellationToken cancellationToken = default);
    Task<Result> DeleteAsync(Guid orderId, CancellationToken cancellationToken = default);
}

public interface IOrderSearchIndexer
{
    bool TryEnqueue(OrderSearchDocument document);
    OrderSearchIndexStats GetStats();
}

public sealed class OrderSearchOptions
{
    public const string SectionName = "Search";

    public string Provider { get; set; } = "InMemory";
    public OrderSearchElasticsearchOptions Elasticsearch { get; set; } = new();
    public int BatchSize { get; set; } = 25;
    public int FlushIntervalMs { get; set; } = 150;
    public int ChannelCapacity { get; set; } = 2048;

    public TimeSpan EffectiveFlushInterval => TimeSpan.FromMilliseconds(Math.Max(10, FlushIntervalMs));
    public int EffectiveBatchSize => Math.Max(1, BatchSize);
    public int EffectiveChannelCapacity => Math.Max(1, ChannelCapacity);
}

public sealed class OrderSearchElasticsearchOptions
{
    public string Url { get; set; } = "http://localhost:9200";
    public string IndexName { get; set; } = "ordergrid-orders";
    public string? ApiKey { get; set; }
    public int TimeoutSeconds { get; set; } = 5;
}

public static class OrderSearchValidation
{
    public static Result<OrderSearchQuery> Validate(OrderSearchQuery query)
    {
        ArgumentNullException.ThrowIfNull(query);

        var errors = new List<FieldError>();

        if (query.Page < 1)
        {
            errors.Add(new FieldError("page", "Page must be at least 1.", ErrorCodes.Search.InvalidQuery));
        }

        if (query.PageSize is < 1 or > 100)
        {
            errors.Add(new FieldError("pageSize", "PageSize must be between 1 and 100.", ErrorCodes.Search.InvalidQuery));
        }
        else if (query.Page >= 1 && ((long)(query.Page - 1) * query.PageSize) + query.PageSize > 10_000)
        {
            errors.Add(new FieldError("page", "Result window (page * pageSize) cannot exceed 10,000.", ErrorCodes.Search.InvalidQuery));
        }

        if (query.MinTotal.HasValue && query.MinTotal.Value < 0)
        {
            errors.Add(new FieldError("minTotal", "MinTotal cannot be negative.", ErrorCodes.Search.InvalidQuery));
        }

        if (query.MaxTotal.HasValue && query.MaxTotal.Value < 0)
        {
            errors.Add(new FieldError("maxTotal", "MaxTotal cannot be negative.", ErrorCodes.Search.InvalidQuery));
        }

        if (query.MinTotal.HasValue && query.MaxTotal.HasValue && query.MinTotal.Value > query.MaxTotal.Value)
        {
            errors.Add(new FieldError("minTotal", "MinTotal cannot exceed MaxTotal.", ErrorCodes.Search.InvalidQuery));
        }

        if (query.FromDate.HasValue && query.ToDate.HasValue && query.FromDate.Value > query.ToDate.Value)
        {
            errors.Add(new FieldError("from", "FromDate cannot be later than ToDate.", ErrorCodes.Search.InvalidQuery));
        }

        if (errors.Count > 0)
        {
            return new ValidationError(
                $"Search query validation failed with {errors.Count} error(s).",
                [.. errors],
                ErrorCodes.Search.InvalidQuery)
                .WithHelp("Fix the listed search query parameters and retry.");
        }

        return query;
    }

    public static string ResolveSortField(OrderSearchQuery query)
    {
        if (!string.IsNullOrWhiteSpace(query.SortBy))
        {
            return query.SortBy.Trim().ToLowerInvariant() switch
            {
                "relevance" or "_score" or "score" => "_score",
                "createdat" or "created_at" => "createdAt",
                "totalamount" or "total_amount" or "total" => "totalAmount",
                "updatedat" or "updated_at" => "updatedAt",
                _ => string.IsNullOrWhiteSpace(query.Query) ? "updatedAt" : "_score"
            };
        }

        return string.IsNullOrWhiteSpace(query.Query) ? "updatedAt" : "_score";
    }
}
