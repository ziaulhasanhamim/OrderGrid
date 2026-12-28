using System.Net.Http.Json;
using System.Text;
using System.Threading.RateLimiting;
using BetterErrors;
using Microsoft.AspNetCore.RateLimiting;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddTransient<CorrelationIdDelegatingHandler>();
builder.Services.AddSingleton<NonBlockingEventStreamHub>();

var ordersUrl = builder.Configuration["Downstream:OrdersUrl"] ?? "http://localhost:5101";
var inventoryUrl = builder.Configuration["Downstream:InventoryUrl"] ?? "http://localhost:5102";
var paymentsUrl = builder.Configuration["Downstream:PaymentsUrl"] ?? "http://localhost:5103";
var notificationsUrl = builder.Configuration["Downstream:NotificationsUrl"] ?? "http://localhost:5104";

void RegisterDownstreamClient(string name, string baseUrl)
{
    builder.Services.AddHttpClient(name, client =>
    {
        client.BaseAddress = new Uri(baseUrl.TrimEnd('/') + "/");
        client.Timeout = TimeSpan.FromSeconds(10);
    })
    .AddHttpMessageHandler<CorrelationIdDelegatingHandler>();
}

RegisterDownstreamClient("orders", ordersUrl);
RegisterDownstreamClient("inventory", inventoryUrl);
RegisterDownstreamClient("payments", paymentsUrl);
RegisterDownstreamClient("notifications", notificationsUrl);

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.OnRejected = async (context, cancellationToken) =>
    {
        var fault = new RateLimitError(
            "Gateway rate limit exceeded. Slow down and retry shortly.",
            ErrorCodes.Gateway.RateLimited)
            .WithHelp("Respect the sliding-window rate limit policy.");
        await fault.ToProblemResult(context.HttpContext).ExecuteAsync(context.HttpContext);
    };

    options.AddSlidingWindowLimiter("edge", limiter =>
    {
        limiter.PermitLimit = 120;
        limiter.Window = TimeSpan.FromMinutes(1);
        limiter.SegmentsPerWindow = 6;
        limiter.QueueLimit = 10;
        limiter.QueueProcessingOrder = QueueProcessingOrder.OldestFirst;
    });
});

builder.Services.AddRequestTimeouts(options =>
{
    options.DefaultPolicy = new Microsoft.AspNetCore.Http.Timeouts.RequestTimeoutPolicy
    {
        Timeout = TimeSpan.FromSeconds(15),
        WriteTimeoutResponse = async context =>
        {
            var fault = new TimeoutError("Gateway request timed out.", ErrorCodes.Gateway.DownstreamTimeout);
            await fault.ToProblemResult(context).ExecuteAsync(context);
        }
    };
});

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.UseRateLimiter();
app.UseRequestTimeouts();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { service = "gateway", status = "live" }));

app.MapGet("/health/ready", async (IHttpClientFactory factory, CancellationToken ct) =>
{
    var checks = await CheckDownstreamsAsync(factory, ct);
    var allHealthy = checks.All(c => c.Status == "healthy");
    var status = new { service = "gateway", status = allHealthy ? "ready" : "degraded", services = checks };
    return allHealthy ? Results.Ok(status) : Results.Json(status, statusCode: StatusCodes.Status503ServiceUnavailable);
});

app.MapGet("/api/v1/system/overview", async (IHttpClientFactory factory, IHostEnvironment env, CancellationToken ct) =>
{
    var checks = await CheckDownstreamsAsync(factory, ct);
    var overview = new SystemOverviewResponse(
        env.EnvironmentName,
        DateTimeOffset.UtcNow,
        new OutboxSnapshot(0, 0, 0),
        0,
        checks);
    return Results.Ok(overview);
})
.WithTags("System")
.RequireRateLimiting("edge");

app.MapEventStreamEndpoints();

// Forward API routes to downstream microservices with BetterErrors ProblemDetails fallback.
MapProxy(app, "/api/v1/orders", "orders");
MapProxy(app, "/api/v1/orders/{**rest}", "orders");
MapProxy(app, "/api/v1/inventory", "inventory");
MapProxy(app, "/api/v1/inventory/{**rest}", "inventory");
MapProxy(app, "/api/v1/payments", "payments");
MapProxy(app, "/api/v1/payments/{**rest}", "payments");
MapProxy(app, "/api/v1/notifications", "notifications");
MapProxy(app, "/api/v1/notifications/{**rest}", "notifications");
MapProxy(app, "/api/v1/dlq", "notifications");
MapProxy(app, "/api/v1/dlq/{**rest}", "notifications");

app.Run();

static void MapProxy(WebApplication app, string pattern, string clientName)
{
    app.MapMethods(pattern, ["GET", "POST", "PUT", "DELETE"], async (
        HttpContext context,
        IHttpClientFactory factory,
        CancellationToken ct) =>
    {
        var client = factory.CreateClient(clientName);
        var target = $"{context.Request.Path.Value?.TrimStart('/')}{context.Request.QueryString}";
        using var requestMessage = new HttpRequestMessage(new HttpMethod(context.Request.Method), target);

        foreach (var header in context.Request.Headers)
        {
            if (header.Key.StartsWith("Content-", StringComparison.OrdinalIgnoreCase)
                || string.Equals(header.Key, "Host", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            requestMessage.Headers.TryAddWithoutValidation(header.Key, header.Value.ToArray());
        }

        if (HttpMethods.IsPost(context.Request.Method) || HttpMethods.IsPut(context.Request.Method))
        {
            using var reader = new StreamReader(context.Request.Body, Encoding.UTF8);
            var body = await reader.ReadToEndAsync(ct);
            requestMessage.Content = new StringContent(body, Encoding.UTF8, context.Request.ContentType ?? "application/json");
        }

        try
        {
            using var response = await client.SendAsync(requestMessage, ct);
            var responseBody = await response.Content.ReadAsStringAsync(ct);
            var contentType = response.Content.Headers.ContentType?.ToString() ?? "application/json";
            return Results.Content(responseBody, contentType, statusCode: (int)response.StatusCode);
        }
        catch (TaskCanceledException) when (!ct.IsCancellationRequested)
        {
            var fault = new TimeoutError(
                $"Downstream service '{clientName}' timed out.",
                ErrorCodes.Gateway.DownstreamTimeout);
            return fault.ToProblemResult(context);
        }
        catch (HttpRequestException ex)
        {
            var fault = new UnavailableError(
                $"Downstream service '{clientName}' is unavailable: {ex.Message}",
                ErrorCodes.Gateway.DownstreamUnavailable);
            return fault.ToProblemResult(context);
        }
    })
    .RequireRateLimiting("edge");
}

static async Task<IReadOnlyList<ServiceHealthSnapshot>> CheckDownstreamsAsync(
    IHttpClientFactory factory,
    CancellationToken ct)
{
    string[] names = ["orders", "inventory", "payments", "notifications"];
    var tasks = names.Select(async name =>
    {
        try
        {
            var client = factory.CreateClient(name);
            using var resp = await client.GetAsync("health/ready", ct);
            return new ServiceHealthSnapshot(
                name,
                resp.IsSuccessStatusCode ? "healthy" : "degraded",
                DateTimeOffset.UtcNow,
                resp.IsSuccessStatusCode ? null : $"HTTP {(int)resp.StatusCode}");
        }
        catch (Exception ex)
        {
            return new ServiceHealthSnapshot(name, "unavailable", DateTimeOffset.UtcNow, ex.Message);
        }
    });

    return await Task.WhenAll(tasks);
}
