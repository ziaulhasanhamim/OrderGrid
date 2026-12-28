using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading.Channels;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using OrderGrid.Contracts;

namespace OrderGrid.BuildingBlocks;

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(StreamEventEnvelope))]
[JsonSerializable(typeof(EventStreamMetrics))]
[JsonSerializable(typeof(OrderPlaced))]
[JsonSerializable(typeof(StockReserved))]
[JsonSerializable(typeof(StockRejected))]
[JsonSerializable(typeof(StockReleased))]
[JsonSerializable(typeof(PaymentAuthorized))]
[JsonSerializable(typeof(PaymentFailed))]
[JsonSerializable(typeof(OrderConfirmed))]
[JsonSerializable(typeof(OrderCancelled))]
[JsonSerializable(typeof(NotificationQueued))]
public sealed partial class StreamEventJsonContext : JsonSerializerContext;

public sealed record EventStreamOptions(int DefaultSubscriberCapacity = 128);

/// <summary>
/// Non-blocking in-memory pub/sub hub backing Server-Sent Events (SSE).
/// Each subscriber gets a bounded <see cref="Channel{T}"/> configured with
/// <see cref="BoundedChannelFullMode.DropOldest"/> so slow clients can never
/// stall order or payment producers.
/// </summary>
public sealed class NonBlockingEventStreamHub
{
    private readonly EventStreamOptions _options;
    private readonly ConcurrentDictionary<Guid, SubscriberState> _subscribers = new();
    private long _publishedCount;
    private long _deliveredCount;
    private long _droppedCount;

    public NonBlockingEventStreamHub(EventStreamOptions? options = null)
    {
        _options = options ?? new EventStreamOptions();
    }

    public int ActiveSubscribers => _subscribers.Count;
    public long PublishedCount => Interlocked.Read(ref _publishedCount);
    public long DeliveredCount => Interlocked.Read(ref _deliveredCount);
    public long DroppedCount => Interlocked.Read(ref _droppedCount);

    public EventStreamMetrics GetMetrics() => new(
        ActiveSubscribers,
        PublishedCount,
        DeliveredCount,
        DroppedCount);

    public void Publish(IIntegrationEvent integrationEvent)
    {
        ArgumentNullException.ThrowIfNull(integrationEvent);

        var dataJson = SerializeEvent(integrationEvent);
        var envelope = new StreamEventEnvelope(
            integrationEvent.EventId,
            integrationEvent.EventType,
            integrationEvent.CorrelationId,
            integrationEvent.OccurredAt,
            dataJson);

        Publish(envelope);
    }

    public void Publish(StreamEventEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        Interlocked.Increment(ref _publishedCount);
        OrderGridDiagnostics.StreamEventsPublished.Add(1, new KeyValuePair<string, object?>("event_type", envelope.EventType));

        foreach (var (_, subscriber) in _subscribers)
        {
            if (subscriber.EventTypeFilter is not null
                && !string.Equals(subscriber.EventTypeFilter, envelope.EventType, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            subscriber.Channel.Writer.TryWrite(envelope);
        }
    }

    public EventStreamSubscription Subscribe(int? subscriberCapacity = null, string? eventTypeFilter = null)
    {
        var capacity = Math.Max(1, subscriberCapacity ?? _options.DefaultSubscriberCapacity);
        var id = Guid.NewGuid();
        var normalizedFilter = string.IsNullOrWhiteSpace(eventTypeFilter) ? null : eventTypeFilter.Trim();

        var channel = Channel.CreateBounded<StreamEventEnvelope>(
            new BoundedChannelOptions(capacity)
            {
                FullMode = BoundedChannelFullMode.DropOldest,
                SingleReader = true,
                SingleWriter = false
            },
            itemDropped: dropped =>
            {
                Interlocked.Increment(ref _droppedCount);
                OrderGridDiagnostics.StreamEventsDropped.Add(1, new KeyValuePair<string, object?>("event_type", dropped.EventType));
            });

        var state = new SubscriberState(id, normalizedFilter, channel);
        _subscribers[id] = state;

        return new EventStreamSubscription(this, state);
    }

    internal void Unsubscribe(Guid id, SubscriberState state)
    {
        if (_subscribers.TryRemove(id, out _))
        {
            state.Channel.Writer.TryComplete();
        }
    }

    internal void RecordDelivered(string eventType)
    {
        Interlocked.Increment(ref _deliveredCount);
        OrderGridDiagnostics.StreamEventsDelivered.Add(1, new KeyValuePair<string, object?>("event_type", eventType));
    }

    private static string SerializeEvent(IIntegrationEvent integrationEvent) => integrationEvent switch
    {
        OrderPlaced e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.OrderPlaced),
        StockReserved e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.StockReserved),
        StockRejected e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.StockRejected),
        StockReleased e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.StockReleased),
        PaymentAuthorized e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.PaymentAuthorized),
        PaymentFailed e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.PaymentFailed),
        OrderConfirmed e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.OrderConfirmed),
        OrderCancelled e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.OrderCancelled),
        NotificationQueued e => JsonSerializer.Serialize(e, StreamEventJsonContext.Default.NotificationQueued),
        _ => JsonSerializer.Serialize(
            new StreamEventEnvelope(
                integrationEvent.EventId,
                integrationEvent.EventType,
                integrationEvent.CorrelationId,
                integrationEvent.OccurredAt,
                "{}"),
            StreamEventJsonContext.Default.StreamEventEnvelope)
    };

    internal sealed record SubscriberState(
        Guid Id,
        string? EventTypeFilter,
        Channel<StreamEventEnvelope> Channel);
}

public sealed class EventStreamSubscription : IDisposable
{
    private readonly NonBlockingEventStreamHub _hub;
    private readonly NonBlockingEventStreamHub.SubscriberState _state;
    private int _disposed;

    internal EventStreamSubscription(NonBlockingEventStreamHub hub, NonBlockingEventStreamHub.SubscriberState state)
    {
        _hub = hub;
        _state = state;
    }

    public Guid SubscriptionId => _state.Id;

    public bool TryRead(out StreamEventEnvelope? envelope)
    {
        if (_state.Channel.Reader.TryRead(out envelope) && envelope is not null)
        {
            _hub.RecordDelivered(envelope.EventType);
            return true;
        }

        return false;
    }

    public async IAsyncEnumerable<StreamEventEnvelope> ReadAllAsync([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var envelope in _state.Channel.Reader.ReadAllAsync(cancellationToken))
        {
            _hub.RecordDelivered(envelope.EventType);
            yield return envelope;
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _hub.Unsubscribe(_state.Id, _state);
        }
    }
}

public static class EventStreamEndpointExtensions
{
    public static IEndpointRouteBuilder MapEventStreamEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/events")
            .WithTags("Events");

        group.MapGet("/stream", async (
            HttpContext httpContext,
            NonBlockingEventStreamHub hub,
            CancellationToken cancellationToken,
            string? eventType = null) =>
        {
            httpContext.Response.Headers.ContentType = "text/event-stream; charset=utf-8";
            httpContext.Response.Headers.CacheControl = "no-cache";
            httpContext.Response.Headers.Connection = "keep-alive";
            httpContext.Response.Headers["X-Accel-Buffering"] = "no";

            using var subscription = hub.Subscribe(eventTypeFilter: eventType);

            try
            {
                await httpContext.Response.WriteAsync(": connected\n\n", cancellationToken);
                await httpContext.Response.Body.FlushAsync(cancellationToken);

                await foreach (var envelope in subscription.ReadAllAsync(cancellationToken))
                {
                    var payload = JsonSerializer.Serialize(envelope, StreamEventJsonContext.Default.StreamEventEnvelope);
                    await httpContext.Response.WriteAsync(
                        $"id: {envelope.Id}\nevent: {envelope.EventType}\ndata: {payload}\n\n",
                        cancellationToken);
                    await httpContext.Response.Body.FlushAsync(cancellationToken);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Client disconnected cleanly.
            }
        })
        .WithName("StreamEvents");

        group.MapGet("/metrics", (NonBlockingEventStreamHub hub) => Results.Ok(hub.GetMetrics()))
            .WithName("GetEventStreamMetrics")
            .Produces<EventStreamMetrics>(StatusCodes.Status200OK);

        return app;
    }
}
