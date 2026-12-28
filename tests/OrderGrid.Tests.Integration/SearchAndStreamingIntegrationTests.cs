using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using OrderGrid.Contracts;
using OrderGrid.Host;
using Xunit;

namespace OrderGrid.Tests.Integration;

public sealed class SearchAndStreamingIntegrationTests(WebApplicationFactory<HostEntryPoint> factory)
    : IClassFixture<WebApplicationFactory<HostEntryPoint>>
{
    private readonly HttpClient _client = factory.CreateClient();

    [Fact]
    public async Task PlaceOrder_IndexesAsynchronouslyForFuzzySearch_AndStreamsViaSse()
    {
        using var sseCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var sseRequest = new HttpRequestMessage(HttpMethod.Get, "/api/v1/events/stream");
        using var sseResponse = await _client.SendAsync(
            sseRequest,
            HttpCompletionOption.ResponseHeadersRead,
            sseCts.Token);

        Assert.Equal(HttpStatusCode.OK, sseResponse.StatusCode);
        Assert.Equal("text/event-stream", sseResponse.Content.Headers.ContentType?.MediaType);

        await using var sseStream = await sseResponse.Content.ReadAsStreamAsync(sseCts.Token);
        using var reader = new StreamReader(sseStream);

        // Read initial ": connected" heartbeat line so subscription is guaranteed live.
        var handshake = await reader.ReadLineAsync(sseCts.Token);
        Assert.Equal(": connected", handshake);

        var customer = $"fuzzy-{Guid.NewGuid():N}@example.com";
        var payload = new CreateOrderRequest(
            customer,
            [new OrderItemDto("SKU-LAPTOP-PRO", 1, 1999.00m, Name: "Organic Chicken Laptop")],
            "USD");

        using var createResp = await _client.PostAsJsonAsync("/api/v1/orders", payload, sseCts.Token);
        Assert.Equal(HttpStatusCode.Created, createResp.StatusCode);
        var created = await createResp.Content.ReadFromJsonAsync<OrderResponse>(cancellationToken: sseCts.Token);
        Assert.NotNull(created);

        // Wait for async search micro-batch indexer to index the confirmed order, querying with typo "chiken"!
        OrderSearchResult? searchResult = null;
        var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (DateTimeOffset.UtcNow < deadline)
        {
            using var searchResp = await _client.GetAsync(
                $"/api/v1/orders/search?q=chiken&status=Confirmed&customerId={Uri.EscapeDataString(customer)}",
                sseCts.Token);
            Assert.Equal(HttpStatusCode.OK, searchResp.StatusCode);
            var candidate = await searchResp.Content.ReadFromJsonAsync<OrderSearchResult>(cancellationToken: sseCts.Token);
            if (candidate is { TotalCount: > 0 })
            {
                searchResult = candidate;
                break;
            }

            await Task.Delay(50, sseCts.Token);
        }

        Assert.NotNull(searchResult);
        var hit = Assert.Single(searchResult!.Items);
        Assert.Equal(created!.Id, hit.Document.Id);
        Assert.Equal(OrderStatus.Confirmed, hit.Document.Status);
        Assert.Equal("InMemory", searchResult.Provider);

        // Collect live SSE events until we observe orders.confirmed.v1 for this order.
        var seenEvents = new List<string>();
        var seenConfirmedForOrder = false;
        while (!seenConfirmedForOrder && DateTimeOffset.UtcNow < deadline)
        {
            var line = await reader.ReadLineAsync(sseCts.Token);
            if (line is null)
            {
                break;
            }

            if (line.StartsWith("event: ", StringComparison.Ordinal))
            {
                seenEvents.Add(line["event: ".Length..]);
            }
            else if (line.StartsWith("data: ", StringComparison.Ordinal))
            {
                var json = line["data: ".Length..];
                if (json.Contains(created.Id.ToString(), StringComparison.OrdinalIgnoreCase)
                    && json.Contains(OrderConfirmed.TypeName, StringComparison.Ordinal))
                {
                    seenConfirmedForOrder = true;
                }
            }
        }

        Assert.Contains(OrderPlaced.TypeName, seenEvents);
        Assert.Contains(OrderConfirmed.TypeName, seenEvents);
        Assert.True(seenConfirmedForOrder);

        // Verify live SSE metrics endpoint reports published & delivered counts.
        var metrics = await _client.GetFromJsonAsync<EventStreamMetrics>("/api/v1/events/metrics", sseCts.Token);
        Assert.NotNull(metrics);
        Assert.True(metrics!.PublishedCount >= 2);
        Assert.True(metrics.DeliveredCount >= 2);
    }

    [Fact]
    public async Task SearchOrders_InvalidPriceRange_Returns400Rfc9457ProblemDetails()
    {
        using var resp = await _client.GetAsync("/api/v1/orders/search?minTotal=500&maxTotal=100");

        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        Assert.Contains("problem+json", resp.Content.Headers.ContentType?.MediaType, StringComparison.OrdinalIgnoreCase);

        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        Assert.Equal(ErrorCodes.Search.InvalidQuery.Value, doc.RootElement.GetProperty("code").GetString());
    }
}
