using System.Text.Json;
using System.Text.Json.Serialization;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service.Search;

/// <summary>
/// Source-generated JSON serialization context for Native AOT-safe Elasticsearch REST payloads.
/// </summary>
[JsonSourceGenerationOptions(
    JsonSerializerDefaults.Web,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(OrderSearchDocument))]
[JsonSerializable(typeof(OrderSearchHit))]
[JsonSerializable(typeof(OrderSearchResult))]
[JsonSerializable(typeof(OrderSearchIndexStats))]
[JsonSerializable(typeof(EsBulkResponse))]
[JsonSerializable(typeof(EsSearchResponse))]
public sealed partial class OrderSearchJsonContext : JsonSerializerContext;

public sealed record EsBulkResponse(
    long Took,
    bool Errors,
    IReadOnlyList<EsBulkItemWrapper>? Items);

public sealed record EsBulkItemWrapper(
    EsBulkItemResult? Index);

public sealed record EsBulkItemResult(
    [property: JsonPropertyName("_id")] string? Id,
    int Status,
    EsErrorDetail? Error);

public sealed record EsErrorDetail(
    string? Type,
    string? Reason);

public sealed record EsSearchResponse(
    long Took,
    EsHitsContainer? Hits);

public sealed record EsHitsContainer(
    EsTotalHits? Total,
    IReadOnlyList<EsHit>? Hits);

public sealed record EsTotalHits(
    long Value,
    string? Relation);

public sealed record EsHit(
    [property: JsonPropertyName("_id")] string? Id,
    [property: JsonPropertyName("_score")] double? Score,
    [property: JsonPropertyName("_source")] OrderSearchDocument? Source,
    IReadOnlyDictionary<string, IReadOnlyList<string>>? Highlight);
