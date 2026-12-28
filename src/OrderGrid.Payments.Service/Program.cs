using OrderGrid.BuildingBlocks;
using OrderGrid.Payments.Service;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddPaymentsService();

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { service = "payments", status = "live" }));
app.MapGet("/health/ready", (PaymentsEngine engine) =>
    Results.Ok(new { service = "payments", status = "ready", circuitBreaker = engine.ProcessorCircuitState.ToString() }));

app.MapPaymentsEndpoints();

app.Run();
