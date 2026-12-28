using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Payments.Service;

public static class PaymentsServiceRegistration
{
    public static IServiceCollection AddPaymentsService(this IServiceCollection services)
    {
        services.AddOrderGridBuildingBlocks();
        services.TryAddSingleton(sp => new PaymentsEngine(sp.GetRequiredService<TimeProvider>()));
        services.AddHostedService<PaymentsEventWorker>();
        return services;
    }

    public static IEndpointRouteBuilder MapPaymentsEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/payments")
            .WithTags("Payments");

        group.MapPost("/authorize", async (
            AuthorizePaymentRequest request,
            PaymentsEngine engine,
            HttpContext httpContext,
            CancellationToken cancellationToken) =>
        {
            var headerFault = httpContext.Request.Headers["X-Payment-Fault-Mode"].FirstOrDefault();
            var effectiveRequest = string.IsNullOrWhiteSpace(request.FaultMode) && !string.IsNullOrWhiteSpace(headerFault)
                ? request with { FaultMode = headerFault }
                : request;

            var result = await engine.AuthorizeAsync(effectiveRequest, cancellationToken);
            return result.ToCreatedHttpResult(p => $"/api/v1/payments/{p.Id}", httpContext);
        })
        .AddEndpointFilter((ctx, next) =>
            new IdempotencyEndpointFilter(ctx.HttpContext.RequestServices.GetRequiredService<IIdempotencyStore>(), "payments")
                .InvokeAsync(ctx, next))
        .WithName("AuthorizePayment")
        .Produces<PaymentResponse>(StatusCodes.Status201Created)
        .ProducesProblem(StatusCodes.Status400BadRequest)
        .ProducesProblem(StatusCodes.Status422UnprocessableEntity)
        .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        group.MapGet("/{id:guid}", (Guid id, PaymentsEngine engine, HttpContext httpContext) =>
            engine.GetById(id).ToHttpResult(httpContext))
            .WithName("GetPayment")
            .Produces<PaymentResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapPost("/{id:guid}/refund", (
            Guid id,
            RefundPaymentRequest request,
            PaymentsEngine engine,
            HttpContext httpContext) =>
            engine.Refund(id, request).ToHttpResult(httpContext))
            .WithName("RefundPayment")
            .Produces<PaymentResponse>(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status404NotFound)
            .ProducesProblem(StatusCodes.Status409Conflict);

        group.MapGet("/circuit-breaker", (PaymentsEngine engine) =>
            Results.Ok(new { state = engine.ProcessorCircuitState.ToString() }))
            .WithName("GetPaymentCircuitState");

        return app;
    }
}
