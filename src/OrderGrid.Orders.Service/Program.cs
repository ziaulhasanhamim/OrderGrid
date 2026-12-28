using OrderGrid.BuildingBlocks;
using OrderGrid.Orders.Service;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddOrdersService(builder.Configuration);

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { service = "orders", status = "live" }));
app.MapGet("/health/ready", (IOutboxStore outbox, IDeadLetterQueue dlq) =>
    Results.Ok(new { service = "orders", status = "ready", outbox = outbox.GetSnapshot(), dlq = dlq.ActiveCount }));

app.MapOrdersEndpoints();

app.Run();

public partial class Program;
