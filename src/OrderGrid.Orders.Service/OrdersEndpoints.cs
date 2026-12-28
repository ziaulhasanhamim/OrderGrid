using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service;

public static class OrdersServiceRegistration
{
    public static IServiceCollection AddOrdersService(this IServiceCollection services)
    {
        services.AddOrderGridBuildingBlocks();
        services.TryAddSingleton<IOrderRepository, InMemoryOrderRepository>();
        services.TryAddSingleton<OrdersAppService>();
        services.AddHostedService<OrdersSagaWorker>();
        return services;
    }

    public static IEndpointRouteBuilder MapOrdersEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/orders")
            .WithTags("Orders");

        group.MapPost("/", (
            CreateOrderRequest request,
            OrdersAppService orders,
            HttpContext httpContext) =>
        {
            var result = orders.CreateOrder(request, httpContext.GetCorrelationId());
            return result.ToCreatedHttpResult(o => $"/api/v1/orders/{o.Id}", httpContext);
        })
        .AddEndpointFilter((ctx, next) =>
            new IdempotencyEndpointFilter(ctx.HttpContext.RequestServices.GetRequiredService<IIdempotencyStore>(), "orders")
                .InvokeAsync(ctx, next))
        .WithName("CreateOrder")
        .Produces<OrderResponse>(StatusCodes.Status201Created)
        .ProducesProblem(StatusCodes.Status400BadRequest)
        .ProducesProblem(StatusCodes.Status409Conflict);

        group.MapGet("/{id:guid}", (Guid id, OrdersAppService orders, HttpContext httpContext) =>
            orders.GetOrder(id).ToHttpResult(httpContext))
        .WithName("GetOrder")
        .Produces<OrderResponse>(StatusCodes.Status200OK)
        .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapGet("/", (
            OrdersAppService orders,
            int page = 1,
            int pageSize = 20,
            OrderStatus? status = null) =>
            Results.Ok(orders.ListOrders(page, pageSize, status)))
        .WithName("ListOrders")
        .Produces<PagedResponse<OrderResponse>>(StatusCodes.Status200OK);

        group.MapPost("/{id:guid}/cancel", (
            Guid id,
            CancelOrderRequest request,
            OrdersAppService orders,
            HttpContext httpContext) =>
            orders.CancelOrder(id, request, httpContext.GetCorrelationId()).ToHttpResult(httpContext))
        .WithName("CancelOrder")
        .Produces<OrderResponse>(StatusCodes.Status200OK)
        .ProducesProblem(StatusCodes.Status404NotFound)
        .ProducesProblem(StatusCodes.Status409Conflict);

        return app;
    }
}
