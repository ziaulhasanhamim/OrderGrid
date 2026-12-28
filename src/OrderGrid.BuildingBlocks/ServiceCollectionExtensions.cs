using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace OrderGrid.BuildingBlocks;

public static class BuildingBlocksServiceCollectionExtensions
{
    public static IServiceCollection AddOrderGridBuildingBlocks(
        this IServiceCollection services,
        OutboxOptions? outboxOptions = null,
        EventBusOptions? eventBusOptions = null)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IIdempotencyStore, InMemoryIdempotencyStore>();
        services.TryAddSingleton<IDeadLetterQueue, InMemoryDeadLetterQueue>();
        services.TryAddSingleton<IOutboxStore, InMemoryOutboxStore>();
        services.TryAddSingleton(outboxOptions ?? new OutboxOptions());
        services.TryAddSingleton(eventBusOptions ?? new EventBusOptions());
        services.TryAddSingleton<NonBlockingEventStreamHub>();
        services.TryAddSingleton<IEventBus, InMemoryEventBus>();
        services.TryAddTransient<CorrelationIdDelegatingHandler>();
        services.AddHostedService<OutboxDispatcherService>();
        return services;
    }
}
