using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service.Search;

namespace OrderGrid.Orders.Service;

public static class OrdersServiceRegistration
{
    public const string SearchBulkheadKey = "orders-search";

    public static IServiceCollection AddOrdersService(
        this IServiceCollection services,
        IConfiguration? configuration = null,
        OrderSearchOptions? searchOptions = null)
    {
        services.AddOrderGridBuildingBlocks();
        services.TryAddSingleton<IOrderRepository, InMemoryOrderRepository>();

        var resolvedSearch = searchOptions ?? new OrderSearchOptions();
        if (configuration is not null && searchOptions is null)
        {
            configuration.GetSection(OrderSearchOptions.SectionName).Bind(resolvedSearch);
        }

        services.TryAddSingleton(resolvedSearch);
        services.TryAddSingleton(resolvedSearch.Elasticsearch);

        if (string.Equals(resolvedSearch.Provider, "Elasticsearch", StringComparison.OrdinalIgnoreCase))
        {
            services.AddHttpClient("ordergrid-elasticsearch", client =>
            {
                if (!string.IsNullOrWhiteSpace(resolvedSearch.Elasticsearch.Url))
                {
                    client.BaseAddress = new Uri(resolvedSearch.Elasticsearch.Url.TrimEnd('/') + "/");
                }

                client.Timeout = TimeSpan.FromSeconds(Math.Max(1, resolvedSearch.Elasticsearch.TimeoutSeconds));
            });

            services.TryAddSingleton<IOrderSearchIndex>(sp =>
            {
                var factory = sp.GetRequiredService<IHttpClientFactory>();
                var esOptions = sp.GetRequiredService<OrderSearchElasticsearchOptions>();
                return new ElasticsearchOrderSearchIndex(factory.CreateClient("ordergrid-elasticsearch"), esOptions);
            });
        }
        else
        {
            services.TryAddSingleton<IOrderSearchIndex, InMemoryOrderSearchIndex>();
        }

        services.TryAddSingleton<OrderSearchIndexWorker>();
        services.TryAddSingleton<IOrderSearchIndexer>(sp => sp.GetRequiredService<OrderSearchIndexWorker>());
        services.AddHostedService(sp => sp.GetRequiredService<OrderSearchIndexWorker>());

        services.TryAddKeyedSingleton(SearchBulkheadKey, (_, _) =>
            new AsyncBulkhead(SearchBulkheadKey, maxConcurrency: 32, BulkheadRejectionMode.RateLimited));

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

        group.MapGet("/search", async (
            IOrderSearchIndex searchIndex,
            [FromKeyedServices(SearchBulkheadKey)] AsyncBulkhead bulkhead,
            HttpContext httpContext,
            CancellationToken cancellationToken,
            string? q = null,
            OrderStatus? status = null,
            string? customerId = null,
            decimal? minTotal = null,
            decimal? maxTotal = null,
            DateTimeOffset? from = null,
            DateTimeOffset? to = null,
            string? sortBy = null,
            bool sortDesc = true,
            int page = 1,
            int pageSize = 20) =>
        {
            var query = new OrderSearchQuery(
                Query: q,
                Status: status,
                CustomerId: customerId,
                MinTotal: minTotal,
                MaxTotal: maxTotal,
                FromDate: from,
                ToDate: to,
                SortBy: sortBy ?? string.Empty,
                SortDescending: sortDesc,
                Page: page,
                PageSize: pageSize);

            var result = await bulkhead.ExecuteAsync(
                ct => searchIndex.SearchAsync(query, ct),
                cancellationToken);

            return result.ToHttpResult(httpContext);
        })
        .WithName("SearchOrders")
        .Produces<OrderSearchResult>(StatusCodes.Status200OK)
        .ProducesProblem(StatusCodes.Status400BadRequest)
        .ProducesProblem(StatusCodes.Status429TooManyRequests)
        .ProducesProblem(StatusCodes.Status502BadGateway)
        .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
        .ProducesProblem(StatusCodes.Status408RequestTimeout);

        group.MapGet("/search/stats", (IOrderSearchIndexer queue, IOrderSearchIndex index) =>
            Results.Ok(new
            {
                provider = index.ProviderName,
                stats = queue.GetStats()
            }))
        .WithName("GetOrderSearchStats");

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
