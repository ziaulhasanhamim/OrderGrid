using System.Buffers;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using BetterErrors;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service.Search;

/// <summary>
/// Zero-dependency, 100% Native AOT-safe Elasticsearch 8.x/9.x REST client.
/// Configures an <c>edge_ngram</c> index analyzer for prefix matching and executes
/// typo-tolerant <c>multi_match</c> queries with <c>fuzziness: "AUTO"</c>,
/// <c>fuzzy_transpositions: true</c>, structured filters, and highlights.
/// </summary>
public sealed class ElasticsearchOrderSearchIndex : IOrderSearchIndex
{
    private const string EdgeNgramAnalyzerName = "ordergrid_edge_ngram_analyzer";
    private const string EdgeNgramFilterName = "ordergrid_edge_ngram_filter";

    private readonly HttpClient _httpClient;
    private readonly OrderSearchElasticsearchOptions _options;
    private readonly string _indexName;

    public ElasticsearchOrderSearchIndex(
        HttpClient httpClient,
        OrderSearchElasticsearchOptions options)
    {
        ArgumentNullException.ThrowIfNull(httpClient);
        ArgumentNullException.ThrowIfNull(options);

        _httpClient = httpClient;
        _options = options;
        _indexName = string.IsNullOrWhiteSpace(options.IndexName)
            ? "ordergrid-orders"
            : options.IndexName.Trim().ToLowerInvariant();

        if (_httpClient.BaseAddress is null && !string.IsNullOrWhiteSpace(options.Url))
        {
            _httpClient.BaseAddress = new Uri(options.Url.TrimEnd('/') + "/");
        }
    }

    public string ProviderName => "Elasticsearch";

    public async Task<Result> EnsureIndexAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            using var headRequest = CreateRequest(HttpMethod.Head, _indexName);
            using var headResponse = await _httpClient.SendAsync(headRequest, cancellationToken);
            if (headResponse.StatusCode == HttpStatusCode.OK)
            {
                return Result.Success;
            }

            var mappingJson = BuildIndexDefinitionJson();
            using var putRequest = CreateRequest(HttpMethod.Put, _indexName);
            putRequest.Content = new StringContent(mappingJson, Encoding.UTF8, "application/json");

            using var putResponse = await _httpClient.SendAsync(putRequest, cancellationToken);
            if (putResponse.IsSuccessStatusCode || putResponse.StatusCode == HttpStatusCode.BadRequest)
            {
                if (putResponse.IsSuccessStatusCode)
                {
                    return Result.Success;
                }

                var body = await putResponse.Content.ReadAsStringAsync(cancellationToken);
                if (body.Contains("resource_already_exists_exception", StringComparison.OrdinalIgnoreCase))
                {
                    return Result.Success;
                }

                return MapHttpError(putResponse.StatusCode, body, "ensure index", ErrorCodes.Search.IndexFailed);
            }

            var errorBody = await putResponse.Content.ReadAsStringAsync(cancellationToken);
            return MapHttpError(putResponse.StatusCode, errorBody, "ensure index", ErrorCodes.Search.IndexFailed);
        }
        catch (Exception ex) when (MapTransportException(ex, "ensure index", cancellationToken) is { } fault)
        {
            return fault;
        }
    }

    public async Task<Result<int>> IndexBatchAsync(
        IReadOnlyList<OrderSearchDocument> documents,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(documents);
        if (documents.Count == 0)
        {
            return 0;
        }

        var ndjson = BuildBulkNdjson(documents);

        try
        {
            using var request = CreateRequest(HttpMethod.Post, "_bulk");
            request.Content = new StringContent(ndjson, Encoding.UTF8, "application/x-ndjson");

            using var response = await _httpClient.SendAsync(request, cancellationToken);
            var responseBody = await response.Content.ReadAsStringAsync(cancellationToken);

            if (!response.IsSuccessStatusCode)
            {
                return MapHttpError(response.StatusCode, responseBody, "bulk index", ErrorCodes.Search.IndexFailed);
            }

            var bulkResponse = JsonSerializer.Deserialize(responseBody, OrderSearchJsonContext.Default.EsBulkResponse);
            if (bulkResponse is null)
            {
                return new DependencyError(
                    "Elasticsearch returned an empty or invalid _bulk response.",
                    ErrorCodes.Search.IndexFailed);
            }

            if (bulkResponse.Errors)
            {
                var firstFailure = bulkResponse.Items?
                    .FirstOrDefault(i => i.Index?.Error is not null)?.Index;
                var detail = firstFailure?.Error is not null
                    ? $"{firstFailure.Error.Type}: {firstFailure.Error.Reason}"
                    : "One or more documents failed during _bulk indexing.";

                return new DependencyError(
                    $"Elasticsearch bulk indexing reported errors: {detail}",
                    ErrorCodes.Search.IndexFailed);
            }

            return documents.Count;
        }
        catch (JsonException ex)
        {
            return new DependencyError(
                $"Failed to parse Elasticsearch _bulk response: {ex.Message}",
                ErrorCodes.Search.IndexFailed);
        }
        catch (Exception ex) when (MapTransportException(ex, "bulk index", cancellationToken) is { } fault)
        {
            return fault;
        }
    }

    public async Task<Result<OrderSearchResult>> SearchAsync(
        OrderSearchQuery query,
        CancellationToken cancellationToken = default)
    {
        var validated = OrderSearchValidation.Validate(query);
        if (validated.TryGetError(out var validationFault))
        {
            return validationFault;
        }

        var searchJson = BuildSearchQueryJson(query);

        try
        {
            using var request = CreateRequest(HttpMethod.Post, $"{_indexName}/_search");
            request.Content = new StringContent(searchJson, Encoding.UTF8, "application/json");

            using var response = await _httpClient.SendAsync(request, cancellationToken);
            var responseBody = await response.Content.ReadAsStringAsync(cancellationToken);

            if (!response.IsSuccessStatusCode)
            {
                return MapHttpError(response.StatusCode, responseBody, "search", ErrorCodes.Search.DependencyFailed);
            }

            var esResponse = JsonSerializer.Deserialize(responseBody, OrderSearchJsonContext.Default.EsSearchResponse);
            if (esResponse is null)
            {
                return new DependencyError(
                    "Elasticsearch returned an empty or invalid _search response.",
                    ErrorCodes.Search.DependencyFailed);
            }

            var hits = (esResponse.Hits?.Hits ?? [])
                .Where(h => h.Source is not null)
                .Select(h => new OrderSearchHit(h.Source!, h.Score ?? 0.0, h.Highlight))
                .ToArray();

            var total = esResponse.Hits?.Total?.Value ?? hits.Length;
            var hasNext = ((long)query.Page * query.PageSize) < total;

            return new OrderSearchResult(
                hits,
                total,
                query.Page,
                query.PageSize,
                hasNext,
                esResponse.Took,
                ProviderName);
        }
        catch (JsonException ex)
        {
            return new DependencyError(
                $"Failed to parse Elasticsearch _search response: {ex.Message}",
                ErrorCodes.Search.DependencyFailed);
        }
        catch (Exception ex) when (MapTransportException(ex, "search", cancellationToken) is { } fault)
        {
            return fault;
        }
    }

    public async Task<Result> DeleteAsync(Guid orderId, CancellationToken cancellationToken = default)
    {
        try
        {
            using var request = CreateRequest(HttpMethod.Delete, $"{_indexName}/_doc/{orderId}");
            using var response = await _httpClient.SendAsync(request, cancellationToken);
            if (response.IsSuccessStatusCode || response.StatusCode == HttpStatusCode.NotFound)
            {
                return Result.Success;
            }

            var body = await response.Content.ReadAsStringAsync(cancellationToken);
            return MapHttpError(response.StatusCode, body, "delete document", ErrorCodes.Search.DependencyFailed);
        }
        catch (Exception ex) when (MapTransportException(ex, "delete document", cancellationToken) is { } fault)
        {
            return fault;
        }
    }

    public string BuildBulkNdjson(IReadOnlyList<OrderSearchDocument> documents)
    {
        var sb = new StringBuilder(documents.Count * 256);
        foreach (var doc in documents)
        {
            sb.Append("{\"index\":{\"_index\":\"");
            sb.Append(_indexName);
            sb.Append("\",\"_id\":\"");
            sb.Append(doc.Id);
            sb.Append("\"}}\n");
            sb.Append(JsonSerializer.Serialize(doc, OrderSearchJsonContext.Default.OrderSearchDocument));
            sb.Append('\n');
        }

        return sb.ToString();
    }

    public static string BuildIndexDefinitionJson()
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();

            writer.WriteStartObject("settings");
            writer.WriteStartObject("analysis");

            writer.WriteStartObject("filter");
            writer.WriteStartObject(EdgeNgramFilterName);
            writer.WriteString("type", "edge_ngram");
            writer.WriteNumber("min_gram", 2);
            writer.WriteNumber("max_gram", 15);
            writer.WriteEndObject();
            writer.WriteEndObject();

            writer.WriteStartObject("analyzer");
            writer.WriteStartObject(EdgeNgramAnalyzerName);
            writer.WriteString("type", "custom");
            writer.WriteString("tokenizer", "standard");
            writer.WriteStartArray("filter");
            writer.WriteStringValue("lowercase");
            writer.WriteStringValue(EdgeNgramFilterName);
            writer.WriteEndArray();
            writer.WriteEndObject();
            writer.WriteEndObject();

            writer.WriteEndObject();
            writer.WriteEndObject();

            writer.WriteStartObject("mappings");
            writer.WriteStartObject("properties");

            WriteKeywordProperty(writer, "id");
            WriteEdgeNgramTextWithKeyword(writer, "orderNumber");
            WriteEdgeNgramTextWithKeyword(writer, "customerId");
            WriteKeywordProperty(writer, "status");
            WriteEdgeNgramTextWithKeyword(writer, "skus");
            WriteEdgeNgramTextWithKeyword(writer, "itemNames");

            writer.WriteStartObject("totalAmount");
            writer.WriteString("type", "double");
            writer.WriteEndObject();

            WriteKeywordProperty(writer, "currency");

            writer.WriteStartObject("version");
            writer.WriteString("type", "integer");
            writer.WriteEndObject();

            WriteKeywordProperty(writer, "reservationId");
            WriteKeywordProperty(writer, "paymentId");

            writer.WriteStartObject("failureReason");
            writer.WriteString("type", "text");
            writer.WriteString("analyzer", EdgeNgramAnalyzerName);
            writer.WriteString("search_analyzer", "standard");
            writer.WriteEndObject();

            WriteKeywordProperty(writer, "failureCode");
            WriteKeywordProperty(writer, "correlationId");

            writer.WriteStartObject("createdAt");
            writer.WriteString("type", "date");
            writer.WriteEndObject();

            writer.WriteStartObject("updatedAt");
            writer.WriteString("type", "date");
            writer.WriteEndObject();

            writer.WriteEndObject();
            writer.WriteEndObject();

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    public static string BuildSearchQueryJson(OrderSearchQuery query)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();

            writer.WriteNumber("from", (query.Page - 1) * query.PageSize);
            writer.WriteNumber("size", query.PageSize);
            writer.WriteBoolean("track_total_hits", true);

            writer.WriteStartObject("query");
            writer.WriteStartObject("bool");

            writer.WriteStartArray("must");
            if (!string.IsNullOrWhiteSpace(query.Query))
            {
                writer.WriteStartObject();
                writer.WriteStartObject("multi_match");
                writer.WriteString("query", query.Query.Trim());
                writer.WriteStartArray("fields");
                writer.WriteStringValue("orderNumber^3");
                writer.WriteStringValue("itemNames^2");
                writer.WriteStringValue("customerId^2");
                writer.WriteStringValue("skus^1.5");
                writer.WriteStringValue("failureReason");
                writer.WriteStringValue("correlationId");
                writer.WriteEndArray();
                writer.WriteString("type", "best_fields");
                writer.WriteString("operator", "or");
                writer.WriteString("fuzziness", "AUTO");
                writer.WriteNumber("prefix_length", 1);
                writer.WriteBoolean("fuzzy_transpositions", true);
                writer.WriteNumber("max_expansions", 50);
                writer.WriteEndObject();
                writer.WriteEndObject();
            }
            else
            {
                writer.WriteStartObject();
                writer.WriteStartObject("match_all");
                writer.WriteEndObject();
                writer.WriteEndObject();
            }
            writer.WriteEndArray();

            var hasFilters = query.Status.HasValue
                || !string.IsNullOrWhiteSpace(query.CustomerId)
                || query.MinTotal.HasValue
                || query.MaxTotal.HasValue
                || query.FromDate.HasValue
                || query.ToDate.HasValue;

            if (hasFilters)
            {
                writer.WriteStartArray("filter");

                if (query.Status.HasValue)
                {
                    writer.WriteStartObject();
                    writer.WriteStartObject("term");
                    writer.WriteString("status", query.Status.Value.ToString());
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                }

                if (!string.IsNullOrWhiteSpace(query.CustomerId))
                {
                    writer.WriteStartObject();
                    writer.WriteStartObject("term");
                    writer.WriteString("customerId.keyword", query.CustomerId.Trim());
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                }

                if (query.MinTotal.HasValue || query.MaxTotal.HasValue)
                {
                    writer.WriteStartObject();
                    writer.WriteStartObject("range");
                    writer.WriteStartObject("totalAmount");
                    if (query.MinTotal.HasValue)
                    {
                        writer.WriteNumber("gte", query.MinTotal.Value);
                    }
                    if (query.MaxTotal.HasValue)
                    {
                        writer.WriteNumber("lte", query.MaxTotal.Value);
                    }
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                }

                if (query.FromDate.HasValue || query.ToDate.HasValue)
                {
                    writer.WriteStartObject();
                    writer.WriteStartObject("range");
                    writer.WriteStartObject("updatedAt");
                    if (query.FromDate.HasValue)
                    {
                        writer.WriteString("gte", query.FromDate.Value.ToString("O"));
                    }
                    if (query.ToDate.HasValue)
                    {
                        writer.WriteString("lte", query.ToDate.Value.ToString("O"));
                    }
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                }

                writer.WriteEndArray();
            }

            writer.WriteEndObject();
            writer.WriteEndObject();

            var sortField = OrderSearchValidation.ResolveSortField(query);
            var sortOrder = query.SortDescending ? "desc" : "asc";
            writer.WriteStartArray("sort");
            writer.WriteStartObject();
            writer.WriteStartObject(sortField);
            writer.WriteString("order", sortOrder);
            writer.WriteEndObject();
            writer.WriteEndObject();
            if (!string.Equals(sortField, "updatedAt", StringComparison.Ordinal))
            {
                writer.WriteStartObject();
                writer.WriteStartObject("updatedAt");
                writer.WriteString("order", "desc");
                writer.WriteEndObject();
                writer.WriteEndObject();
            }
            writer.WriteEndArray();

            if (!string.IsNullOrWhiteSpace(query.Query))
            {
                writer.WriteStartObject("highlight");
                writer.WriteStartArray("pre_tags");
                writer.WriteStringValue("<mark>");
                writer.WriteEndArray();
                writer.WriteStartArray("post_tags");
                writer.WriteStringValue("</mark>");
                writer.WriteEndArray();
                writer.WriteStartObject("fields");
                WriteEmptyObject(writer, "orderNumber");
                WriteEmptyObject(writer, "itemNames");
                WriteEmptyObject(writer, "customerId");
                WriteEmptyObject(writer, "skus");
                WriteEmptyObject(writer, "failureReason");
                writer.WriteEndObject();
                writer.WriteEndObject();
            }

            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private HttpRequestMessage CreateRequest(HttpMethod method, string relativePath)
    {
        var request = new HttpRequestMessage(method, relativePath);
        if (!string.IsNullOrWhiteSpace(_options.ApiKey))
        {
            request.Headers.Authorization = new AuthenticationHeaderValue("ApiKey", _options.ApiKey);
        }

        return request;
    }

    private static void WriteKeywordProperty(Utf8JsonWriter writer, string name)
    {
        writer.WriteStartObject(name);
        writer.WriteString("type", "keyword");
        writer.WriteEndObject();
    }

    private static void WriteEdgeNgramTextWithKeyword(Utf8JsonWriter writer, string name)
    {
        writer.WriteStartObject(name);
        writer.WriteString("type", "text");
        writer.WriteString("analyzer", EdgeNgramAnalyzerName);
        writer.WriteString("search_analyzer", "standard");
        writer.WriteStartObject("fields");
        writer.WriteStartObject("keyword");
        writer.WriteString("type", "keyword");
        writer.WriteNumber("ignore_above", 256);
        writer.WriteEndObject();
        writer.WriteEndObject();
        writer.WriteEndObject();
    }

    private static void WriteEmptyObject(Utf8JsonWriter writer, string name)
    {
        writer.WriteStartObject(name);
        writer.WriteEndObject();
    }

    private static Fault MapHttpError(HttpStatusCode statusCode, string body, string operation, ErrorCode code)
    {
        var snippet = body.Length > 300 ? body[..300] : body;
        var message = $"Elasticsearch {operation} failed with HTTP {(int)statusCode}: {snippet}";

        return statusCode switch
        {
            HttpStatusCode.RequestTimeout or HttpStatusCode.GatewayTimeout
                => new TimeoutError(message, ErrorCodes.Search.Timeout),
            HttpStatusCode.ServiceUnavailable
                => new UnavailableError(message, ErrorCodes.Search.Unavailable),
            _ => new DependencyError(message, code)
        };
    }

    private static Fault? MapTransportException(Exception ex, string operation, CancellationToken callerToken)
        => ex switch
        {
            OperationCanceledException when !callerToken.IsCancellationRequested
                => new TimeoutError($"Elasticsearch {operation} timed out.", ErrorCodes.Search.Timeout),
            HttpRequestException httpEx
                => new UnavailableError($"Elasticsearch is unreachable during {operation}: {httpEx.Message}", ErrorCodes.Search.Unavailable),
            _ => null
        };
}
