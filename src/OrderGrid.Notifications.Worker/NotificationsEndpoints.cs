using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Notifications.Worker;

public static class NotificationsServiceRegistration
{
    public static IServiceCollection AddNotificationsWorker(this IServiceCollection services)
    {
        services.AddOrderGridBuildingBlocks();
        services.TryAddSingleton<NotificationDispatcher>();
        services.AddHostedService<NotificationsEventWorker>();
        return services;
    }

    public static IEndpointRouteBuilder MapNotificationsEndpoints(this IEndpointRouteBuilder app)
    {
        var notifGroup = app.MapGroup("/api/v1/notifications")
            .WithTags("Notifications");

        notifGroup.MapGet("/", (NotificationDispatcher dispatcher) => Results.Ok(dispatcher.List()))
            .WithName("ListNotifications")
            .Produces<IReadOnlyList<NotificationRecordResponse>>(StatusCodes.Status200OK);

        notifGroup.MapGet("/orders/{orderId:guid}", (Guid orderId, NotificationDispatcher dispatcher) =>
            Results.Ok(dispatcher.ListByOrder(orderId)))
            .WithName("ListOrderNotifications")
            .Produces<IReadOnlyList<NotificationRecordResponse>>(StatusCodes.Status200OK);

        var dlqGroup = app.MapGroup("/api/v1/dlq")
            .WithTags("Dead-Letter Queue");

        dlqGroup.MapGet("/", (IDeadLetterQueue dlq, bool includeReplayed = true) =>
        {
            var items = dlq.List(includeReplayed)
                .Select(m => new DeadLetterSummary(
                    m.Id, m.EventType, m.ConsumerGroup, m.CorrelationId,
                    m.Attempts, m.ErrorCode, m.ErrorMessage, m.FailedAt, m.Replayed))
                .ToList();
            return Results.Ok(items);
        })
        .WithName("ListDeadLetters")
        .Produces<IReadOnlyList<DeadLetterSummary>>(StatusCodes.Status200OK);

        dlqGroup.MapPost("/{id:guid}/replay", async (
            Guid id,
            IEventBus eventBus,
            HttpContext httpContext,
            CancellationToken cancellationToken) =>
        {
            var result = await eventBus.ReplayDeadLetterAsync(id, cancellationToken);
            return result.IsSuccess
                ? Results.Ok(new { id, replayed = true })
                : result.ToHttpResult(httpContext);
        })
        .WithName("ReplayDeadLetter")
        .Produces(StatusCodes.Status200OK)
        .ProducesProblem(StatusCodes.Status404NotFound);

        return app;
    }
}
