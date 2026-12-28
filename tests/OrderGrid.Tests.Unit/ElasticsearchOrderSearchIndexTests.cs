using System.Net;
using System.Text;
using System.Text.Json;
using BetterErrors;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service.Search;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class ElasticsearchOrderSearchIndexTests
{
    private static readonly OrderSearchElasticsearchOptions DefaultOptions = new()
    {
        Url = "http://es.local:9200",
        IndexName = "ordergrid-orders",
        ApiKey = "test-api-key"
    };

    [Fact]
    public async Task EnsureIndexAsync_WhenIndexMissing_SendsPutWithEdgeNgramAnalyzerAndFieldMappings()
    {
        var requests = new List<(HttpMethod Method, string Path, string? Body, string? Auth)>();
        var handler = new StubHttpMessageHandler(async (req, ct) =>
        {
            var body = req.Content is not null ? await req.Content.ReadAsStringAsync(ct) : null;
            requests.Add((req.Method, req.RequestUri!.AbsolutePath, body, req.Headers.Authorization?.ToString()));
            return req.Method == HttpMethod.Head
                ? new HttpResponseMessage(HttpStatusCode.NotFound)
                : JsonResponse(HttpStatusCode.OK, "{\"acknowledged\":true}");
        });

        using var client = new HttpClient(handler);
        var index = new ElasticsearchOrderSearchIndex(client, DefaultOptions);

        var result = await index.EnsureIndexAsync();

        Assert.True(result.IsSuccess);
        Assert.Equal(2, requests.Count);
        Assert.Equal(HttpMethod.Head, requests[0].Method);
        Assert.Equal("/ordergrid-orders", requests[0].Path);
        Assert.Equal("ApiKey test-api-key", requests[0].Auth);

        Assert.Equal(HttpMethod.Put, requests[1].Method);
        Assert.Equal("/ordergrid-orders", requests[1].Path);
        var json = requests[1].Body!;
        Assert.Contains("edge_ngram", json, StringComparison.Ordinal);
        Assert.Contains("\"search_analyzer\":\"standard\"", json, StringComparison.Ordinal);
        Assert.Contains("\"itemNames\"", json, StringComparison.Ordinal);
        Assert.Contains("\"orderNumber\"", json, StringComparison.Ordinal);
        Assert.Contains("\"totalAmount\":{\"type\":\"double\"}", json, StringComparison.Ordinal);
        Assert.Contains("\"updatedAt\":{\"type\":\"date\"}", json, StringComparison.Ordinal);
        Assert.Contains("\"status\":{\"type\":\"keyword\"}", json, StringComparison.Ordinal);
    }

    [Fact]
    public async Task IndexBatchAsync_SendsValidNdjsonBulkPayloadWithApiKeyHeader()
    {
        string? capturedBody = null;
        string? capturedMediaType = null;
        string? capturedAuth = null;
        string? capturedPath = null;

        var handler = new StubHttpMessageHandler(async (req, ct) =>
        {
            capturedPath = req.RequestUri!.AbsolutePath;
            capturedMediaType = req.Content?.Headers.ContentType?.MediaType;
            capturedAuth = req.Headers.Authorization?.ToString();
            capturedBody = await req.Content!.ReadAsStringAsync(ct);
            return JsonResponse(HttpStatusCode.OK, "{\"took\":4,\"errors\":false,\"items\":[]}");
        });

        using var client = new HttpClient(handler);
        var index = new ElasticsearchOrderSearchIndex(client, DefaultOptions);

        var now = DateTimeOffset.UtcNow;
        var doc1 = CreateSampleDoc("Organic Chicken Breast", "alice@example.com", 42.50m, now);
        var doc2 = CreateSampleDoc("Laptop Pro 16", "bob@example.com", 1999.00m, now);

        var result = await index.IndexBatchAsync([doc1, doc2]);

        Assert.True(result.IsSuccess);
        Assert.Equal(2, result.GetValue());
        Assert.Equal("/_bulk", capturedPath);
        Assert.Equal("application/x-ndjson", capturedMediaType);
        Assert.Equal("ApiKey test-api-key", capturedAuth);

        Assert.NotNull(capturedBody);
        Assert.EndsWith("\n", capturedBody!, StringComparison.Ordinal);
        var lines = capturedBody!.Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.Equal(4, lines.Length);

        using var action1 = JsonDocument.Parse(lines[0]);
        Assert.Equal("ordergrid-orders", action1.RootElement.GetProperty("index").GetProperty("_index").GetString());
        Assert.Equal(doc1.Id.ToString(), action1.RootElement.GetProperty("index").GetProperty("_id").GetString());

        using var source1 = JsonDocument.Parse(lines[1]);
        Assert.Equal("Organic Chicken Breast", source1.RootElement.GetProperty("itemNames")[0].GetString());
    }

    [Fact]
    public async Task SearchAsync_SendsFuzzyBoolQueryWithHighlightsAndParsesResponse()
    {
        string? capturedQuery = null;
        string? capturedPath = null;
        var doc = CreateSampleDoc("Organic Chicken Breast", "alice@example.com", 45.00m, DateTimeOffset.UtcNow);
        var docJson = JsonSerializer.Serialize(doc, OrderSearchJsonContext.Default.OrderSearchDocument);

        var handler = new StubHttpMessageHandler(async (req, ct) =>
        {
            capturedPath = req.RequestUri!.AbsolutePath;
            capturedQuery = await req.Content!.ReadAsStringAsync(ct);

            var esPayload = $$"""
                {
                  "took": 7,
                  "hits": {
                    "total": { "value": 1, "relation": "eq" },
                    "hits": [
                      {
                        "_id": "{{doc.Id}}",
                        "_score": 5.42,
                        "_source": {{docJson}},
                        "highlight": {
                          "itemNames": ["Organic <mark>Chicken</mark> Breast"]
                        }
                      }
                    ]
                  }
                }
                """;
            return JsonResponse(HttpStatusCode.OK, esPayload);
        });

        using var client = new HttpClient(handler);
        var index = new ElasticsearchOrderSearchIndex(client, DefaultOptions);

        var query = new OrderSearchQuery(
            Query: "chiken",
            Status: OrderStatus.Confirmed,
            CustomerId: "alice@example.com",
            MinTotal: 10m,
            MaxTotal: 100m,
            Page: 2,
            PageSize: 10);

        var result = await index.SearchAsync(query);

        Assert.True(result.IsSuccess);
        Assert.Equal("/ordergrid-orders/_search", capturedPath);
        Assert.NotNull(capturedQuery);

        // Verify fuzzy multi_match, transpositions, prefix_length, filters, and highlights
        Assert.Contains("\"fuzziness\":\"AUTO\"", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"fuzzy_transpositions\":true", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"prefix_length\":1", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"multi_match\"", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"highlight\"", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"from\":10", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"size\":10", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"term\":{\"status\":\"Confirmed\"}", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"term\":{\"customerId.keyword\":\"alice@example.com\"}", capturedQuery!, StringComparison.Ordinal);
        Assert.Contains("\"range\":{\"totalAmount\":{\"gte\":10,\"lte\":100}}", capturedQuery!, StringComparison.Ordinal);

        var searchResult = result.GetValue();
        Assert.Equal("Elasticsearch", searchResult.Provider);
        Assert.Equal(7, searchResult.TookMs);
        Assert.Equal(1, searchResult.TotalCount);
        var hit = Assert.Single(searchResult.Items);
        Assert.Equal(doc.Id, hit.Document.Id);
        Assert.Equal(5.42, hit.Score);
        Assert.NotNull(hit.Highlights);
        Assert.Contains("<mark>Chicken</mark>", hit.Highlights!["itemNames"][0], StringComparison.Ordinal);
    }

    [Fact]
    public async Task IndexBatchAsync_WhenElasticsearchReportsItemErrors_ReturnsDependencyError()
    {
        var handler = new StubHttpMessageHandler((_, _) => Task.FromResult(JsonResponse(
            HttpStatusCode.OK,
            """
            {
              "took": 2,
              "errors": true,
              "items": [
                { "index": { "_id": "abc", "status": 400, "error": { "type": "mapper_parsing_exception", "reason": "bad field" } } }
              ]
            }
            """)));

        using var client = new HttpClient(handler);
        var index = new ElasticsearchOrderSearchIndex(client, DefaultOptions);

        var result = await index.IndexBatchAsync([CreateSampleDoc("Widget", "u@example.com", 10m, DateTimeOffset.UtcNow)]);

        Assert.True(result.IsFailure);
        Assert.IsType<DependencyError>(result.Error);
        Assert.Equal(ErrorCodes.Search.IndexFailed, result.Error.Code);
        Assert.Equal("Elasticsearch bulk indexing reported document errors.", result.Error.Message);
        Assert.DoesNotContain("mapper_parsing_exception", result.Error.Message, StringComparison.Ordinal);

        var overflow = OrderSearchValidation.Validate(new OrderSearchQuery(Page: 200_000_000, PageSize: 100));
        Assert.True(overflow.IsFailure);
        Assert.IsType<ValidationError>(overflow.Error);
    }

    [Fact]
    public async Task SearchAsync_MapsTransportAndHttpFailuresToBetterErrors()
    {
        var query = new OrderSearchQuery(Query: "chicken");

        // HttpRequestException -> UnavailableError
        using (var c1 = new HttpClient(new StubHttpMessageHandler((_, _) => throw new HttpRequestException("connection refused"))))
        {
            var r1 = await new ElasticsearchOrderSearchIndex(c1, DefaultOptions).SearchAsync(query);
            Assert.IsType<UnavailableError>(r1.Error);
            Assert.Equal(ErrorCodes.Search.Unavailable, r1.Error.Code);
        }

        // TaskCanceledException (not caller cancelled) -> TimeoutError
        using (var c2 = new HttpClient(new StubHttpMessageHandler((_, _) => throw new TaskCanceledException("timed out"))))
        {
            var r2 = await new ElasticsearchOrderSearchIndex(c2, DefaultOptions).SearchAsync(query);
            Assert.IsType<TimeoutError>(r2.Error);
            Assert.Equal(ErrorCodes.Search.Timeout, r2.Error.Code);
        }

        // HTTP 502 -> DependencyError
        using (var c3 = new HttpClient(new StubHttpMessageHandler((_, _) =>
            Task.FromResult(JsonResponse(HttpStatusCode.BadGateway, "bad gateway")))))
        {
            var r3 = await new ElasticsearchOrderSearchIndex(c3, DefaultOptions).SearchAsync(query);
            Assert.IsType<DependencyError>(r3.Error);
            Assert.Equal(ErrorCodes.Search.DependencyFailed, r3.Error.Code);
        }

        // HTTP 503 -> UnavailableError
        using (var c4 = new HttpClient(new StubHttpMessageHandler((_, _) =>
            Task.FromResult(JsonResponse(HttpStatusCode.ServiceUnavailable, "cluster red")))))
        {
            var r4 = await new ElasticsearchOrderSearchIndex(c4, DefaultOptions).SearchAsync(query);
            Assert.IsType<UnavailableError>(r4.Error);
            Assert.Equal(ErrorCodes.Search.Unavailable, r4.Error.Code);
        }

        // HTTP 504 -> TimeoutError
        using (var c5 = new HttpClient(new StubHttpMessageHandler((_, _) =>
            Task.FromResult(JsonResponse(HttpStatusCode.GatewayTimeout, "gateway timeout")))))
        {
            var r5 = await new ElasticsearchOrderSearchIndex(c5, DefaultOptions).SearchAsync(query);
            Assert.IsType<TimeoutError>(r5.Error);
            Assert.Equal(ErrorCodes.Search.Timeout, r5.Error.Code);
        }
    }

    private static OrderSearchDocument CreateSampleDoc(string itemName, string customerId, decimal total, DateTimeOffset now)
    {
        var id = Guid.NewGuid();
        return new OrderSearchDocument(
            id,
            OrderSearchDocument.FormatOrderNumber(id),
            customerId,
            OrderStatus.Confirmed,
            ["SKU-TEST-1"],
            [itemName],
            total,
            "USD",
            2,
            Guid.NewGuid(),
            Guid.NewGuid(),
            null,
            null,
            "corr-es",
            now,
            now);
    }

    private static HttpResponseMessage JsonResponse(HttpStatusCode status, string json) => new(status)
    {
        Content = new StringContent(json, Encoding.UTF8, "application/json")
    };

    private sealed class StubHttpMessageHandler(
        Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> handler) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => handler(request, cancellationToken);
    }
}
