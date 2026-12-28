using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc.Testing;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service;
using Xunit;

namespace OrderGrid.Tests.Integration;

public sealed class OrdersHttpContractTests(WebApplicationFactory<OrdersAppService> factory)
    : IClassFixture<WebApplicationFactory<OrdersAppService>>
{
    private readonly HttpClient _client = factory.CreateClient();

    [Fact]
    public async Task PostOrder_WithIdempotencyKey_ReplaysCachedResponseWithoutDuplicating()
    {
        var key = $"idem-{Guid.NewGuid():N}";
        var correlationId = $"corr-{Guid.NewGuid():N}";
        var payload = new CreateOrderRequest(
            "http-user@example.com",
            [new OrderItemDto("SKU-KEYBOARD-MX", 2, 149.00m)],
            "USD");

        using var req1 = new HttpRequestMessage(HttpMethod.Post, "/api/v1/orders")
        {
            Content = JsonContent.Create(payload)
        };
        req1.Headers.Add(IdempotencyConstants.HeaderName, key);
        req1.Headers.Add(CorrelationConstants.HeaderName, correlationId);

        using var resp1 = await _client.SendAsync(req1);
        Assert.Equal(HttpStatusCode.Created, resp1.StatusCode);
        Assert.Equal(correlationId, resp1.Headers.GetValues(CorrelationConstants.HeaderName).Single());
        var created = await resp1.Content.ReadFromJsonAsync<OrderResponse>();
        Assert.NotNull(created);

        using var req2 = new HttpRequestMessage(HttpMethod.Post, "/api/v1/orders")
        {
            Content = JsonContent.Create(payload)
        };
        req2.Headers.Add(IdempotencyConstants.HeaderName, key);

        using var resp2 = await _client.SendAsync(req2);
        Assert.Equal(HttpStatusCode.Created, resp2.StatusCode);
        Assert.Equal("true", resp2.Headers.GetValues("X-Idempotency-Replay").Single());
        var replayed = await resp2.Content.ReadFromJsonAsync<OrderResponse>();
        Assert.NotNull(replayed);
        Assert.Equal(created!.Id, replayed!.Id);
    }

    [Fact]
    public async Task PostOrder_InvalidPayload_ReturnsRfc9457ProblemDetailsWithBetterErrorsCode()
    {
        var payload = new CreateOrderRequest("", [], "XX");
        using var resp = await _client.PostAsJsonAsync("/api/v1/orders", payload);

        Assert.Equal(HttpStatusCode.BadRequest, resp.StatusCode);
        Assert.Contains("problem+json", resp.Content.Headers.ContentType?.MediaType, StringComparison.OrdinalIgnoreCase);

        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        var root = doc.RootElement;
        Assert.Equal(400, root.GetProperty("status").GetInt32());
        Assert.Equal(ErrorCodes.Orders.ValidationFailed.Value, root.GetProperty("code").GetString());
        Assert.Equal("Validation", root.GetProperty("category").GetString());
        Assert.False(root.GetProperty("retryable").GetBoolean());
        Assert.True(root.TryGetProperty("errors", out _));
        Assert.True(root.TryGetProperty("correlationId", out _));
    }

    [Fact]
    public async Task GetOrder_UnknownId_Returns404ProblemDetails()
    {
        using var resp = await _client.GetAsync($"/api/v1/orders/{Guid.NewGuid()}");

        Assert.Equal(HttpStatusCode.NotFound, resp.StatusCode);
        using var doc = JsonDocument.Parse(await resp.Content.ReadAsStringAsync());
        Assert.Equal(ErrorCodes.Orders.NotFound.Value, doc.RootElement.GetProperty("code").GetString());
    }

    [Fact]
    public async Task CancelOrder_StaleVersion_Returns409ProblemDetails()
    {
        var payload = new CreateOrderRequest("ver-user@example.com", [new OrderItemDto("SKU-DOCK-TB4", 1, 199m)]);
        using var createResp = await _client.PostAsJsonAsync("/api/v1/orders", payload);
        var created = await createResp.Content.ReadFromJsonAsync<OrderResponse>();
        Assert.NotNull(created);

        using var cancelResp = await _client.PostAsJsonAsync(
            $"/api/v1/orders/{created!.Id}/cancel",
            new CancelOrderRequest("Stale attempt", ExpectedVersion: 99));

        Assert.Equal(HttpStatusCode.Conflict, cancelResp.StatusCode);
        using var doc = JsonDocument.Parse(await cancelResp.Content.ReadAsStringAsync());
        Assert.Equal(ErrorCodes.Orders.ConcurrencyConflict.Value, doc.RootElement.GetProperty("code").GetString());
    }
}
