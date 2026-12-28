using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Inventory.Service;

public static class InventoryServiceRegistration
{
    public static IServiceCollection AddInventoryService(
        this IServiceCollection services,
        ReservationOptions? options = null)
    {
        services.AddOrderGridBuildingBlocks();
        services.TryAddSingleton(options ?? new ReservationOptions());
        services.TryAddSingleton(sp => new InventoryLedger(
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ReservationOptions>()));
        services.AddHostedService<InventoryEventWorker>();
        services.AddHostedService<ReservationExpiryWorker>();
        return services;
    }

    public static IEndpointRouteBuilder MapInventoryEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/inventory")
            .WithTags("Inventory");

        group.MapGet("/", (InventoryLedger ledger) => Results.Ok(ledger.ListAll()))
            .WithName("ListInventory")
            .Produces<IReadOnlyList<InventoryItemResponse>>(StatusCodes.Status200OK);

        group.MapGet("/{sku}", (string sku, InventoryLedger ledger, HttpContext httpContext) =>
            ledger.GetSku(sku).ToHttpResult(httpContext))
            .WithName("GetInventorySku")
            .Produces<InventoryItemResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapPut("/{sku}/stock", (
            string sku,
            UpdateStockRequest request,
            InventoryLedger ledger,
            HttpContext httpContext) =>
            ledger.UpdateStock(sku, request).ToHttpResult(httpContext))
            .WithName("UpdateInventoryStock")
            .Produces<InventoryItemResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status409Conflict);

        group.MapPost("/reservations/{orderId:guid}/release", (
            Guid orderId,
            ReleaseReservationRequest request,
            InventoryLedger ledger,
            IOutboxStore outboxStore,
            TimeProvider timeProvider,
            HttpContext httpContext) =>
        {
            var released = ledger.ReleaseReservation(orderId, request.Reason);
            if (released is int units && units > 0)
            {
                outboxStore.Enqueue(new StockReleased(
                    Guid.NewGuid(),
                    timeProvider.GetUtcNow(),
                    httpContext.GetCorrelationId(),
                    orderId,
                    request.Reason,
                    units));
            }

            return released.ToHttpResult(httpContext, count => Results.Ok(new { orderId, unitsReleased = count }));
        })
        .WithName("ReleaseReservation")
        .Produces(StatusCodes.Status200OK);

        return app;
    }
}
