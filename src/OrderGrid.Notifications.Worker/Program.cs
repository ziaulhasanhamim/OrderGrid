using OrderGrid.BuildingBlocks;
using OrderGrid.Notifications.Worker;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddNotificationsWorker();

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { service = "notifications", status = "live" }));
app.MapGet("/health/ready", (IDeadLetterQueue dlq, NotificationDispatcher dispatcher) =>
    Results.Ok(new { service = "notifications", status = "ready", dlq = dlq.ActiveCount, delivered = dispatcher.List().Count }));

app.MapNotificationsEndpoints();

app.Run();
