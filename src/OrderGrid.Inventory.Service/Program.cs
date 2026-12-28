using OrderGrid.BuildingBlocks;
using OrderGrid.Inventory.Service;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOpenApi();
builder.Services.AddInventoryService();

var app = builder.Build();

app.UseMiddleware<CorrelationIdMiddleware>();
app.MapOpenApi();

app.MapGet("/health/live", () => Results.Ok(new { service = "inventory", status = "live" }));
app.MapGet("/health/ready", (InventoryLedger ledger) =>
    Results.Ok(new { service = "inventory", status = "ready", skuCount = ledger.ListAll().Count }));

app.MapInventoryEndpoints();

app.Run();
