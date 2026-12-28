using System.Threading.RateLimiting;
using BetterErrors;
using Microsoft.AspNetCore.RateLimiting;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using OrderGrid.Inventory.Service;
using OrderGrid.Notifications.Worker;
using OrderGrid.Orders.Service;
using OrderGrid.Payments.Service;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddOrderGridBuildingBlocks();
builder.Services.AddOrdersService(builder.Configuration);
builder.Services.AddInventoryService();
builder.Services.AddPaymentsService();
builder.Services.AddNotificationsWorker();

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
    options.OnRejected = async (context, _) =>
    {
        var fault = new RateLimitError("Rate limit exceeded.", ErrorCodes.Gateway.RateLimited);
        await fault.ToProblemResult(context.HttpContext).ExecuteAsync(context.HttpContext);
    };
    options.AddSlidingWindowLimiter("default", limiter =>
    {
        limiter.PermitLimit = 200;
        limiter.Window = TimeSpan.FromMinutes(1);
        limiter.SegmentsPerWindow = 6;
    });
});

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.UseRateLimiter();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { host = "OrderGrid.Host", status = "live" }));
app.MapGet("/health/ready", (IOutboxStore outbox, IDeadLetterQueue dlq) =>
    Results.Ok(new
    {
        host = "OrderGrid.Host",
        status = "ready",
        outbox = outbox.GetSnapshot(),
        deadLetterCount = dlq.ActiveCount
    }));

app.MapGet("/api/v1/system/overview", (
    IHostEnvironment env,
    IOutboxStore outbox,
    IDeadLetterQueue dlq,
    InventoryLedger inventory,
    PaymentsEngine payments) =>
{
    var now = DateTimeOffset.UtcNow;
    var overview = new SystemOverviewResponse(
        env.EnvironmentName,
        now,
        outbox.GetSnapshot(),
        dlq.ActiveCount,
        [
            new ServiceHealthSnapshot("orders", "healthy", now),
            new ServiceHealthSnapshot("inventory", "healthy", now, $"SKUs: {inventory.ListAll().Count}"),
            new ServiceHealthSnapshot("payments", "healthy", now, $"Circuit: {payments.ProcessorCircuitState}"),
            new ServiceHealthSnapshot("notifications", "healthy", now)
        ]);
    return Results.Ok(overview);
})
.WithTags("System")
.RequireRateLimiting("default");

app.MapOrdersEndpoints();
app.MapInventoryEndpoints();
app.MapPaymentsEndpoints();
app.MapNotificationsEndpoints();
app.MapEventStreamEndpoints();

app.Run();

namespace OrderGrid.Host
{
    public sealed class HostEntryPoint;
}
