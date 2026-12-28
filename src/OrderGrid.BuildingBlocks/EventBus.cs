using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;
using BetterErrors;
using Microsoft.Extensions.Logging;
using OrderGrid.Contracts;

namespace OrderGrid.BuildingBlocks;

public sealed class DeadLetterMessage
{
    public required Guid Id { get; init; }
    public required string EventType { get; init; }
    public required string ConsumerGroup { get; init; }
    public required string PayloadJson { get; init; }
    public required string CorrelationId { get; init; }
    public required int Attempts { get; init; }
    public required string ErrorCode { get; init; }
    public required string ErrorMessage { get; init; }
    public required DateTimeOffset FailedAt { get; init; }
    public bool Replayed { get; set; }
    public DateTimeOffset? ReplayedAt { get; set; }
}

[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix", Justification = "Dead-letter queue is the canonical messaging term.")]
public interface IDeadLetterQueue
{
    void Enqueue(DeadLetterMessage message);
    IReadOnlyList<DeadLetterMessage> List(bool includeReplayed = true);
    Result<DeadLetterMessage> GetById(Guid id);
    Result MarkReplayed(Guid id);
    int ActiveCount { get; }
}

[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix", Justification = "Dead-letter queue is the canonical messaging term.")]
public sealed class InMemoryDeadLetterQueue : IDeadLetterQueue
{
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, DeadLetterMessage> _messages = [];
    private readonly TimeProvider _timeProvider;

    public InMemoryDeadLetterQueue(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public int ActiveCount
    {
        get
        {
            lock (_gate)
            {
                return _messages.Values.Count(m => !m.Replayed);
            }
        }
    }

    public void Enqueue(DeadLetterMessage message)
    {
        lock (_gate)
        {
            _messages[message.Id] = message;
        }

        OrderGridDiagnostics.DeadLetteredEvents.Add(1, new KeyValuePair<string, object?>("consumer_group", message.ConsumerGroup));
    }

    public IReadOnlyList<DeadLetterMessage> List(bool includeReplayed = true)
    {
        lock (_gate)
        {
            return _messages.Values
                .Where(m => includeReplayed || !m.Replayed)
                .OrderByDescending(m => m.FailedAt)
                .ToList();
        }
    }

    public Result<DeadLetterMessage> GetById(Guid id)
    {
        lock (_gate)
        {
            return _messages.TryGetValue(id, out var message)
                ? message
                : Fault.NotFoundFor("DeadLetterMessage", id).WithCode(ErrorCodes.Messaging.DeadLetterNotFound);
        }
    }

    public Result MarkReplayed(Guid id)
    {
        lock (_gate)
        {
            if (!_messages.TryGetValue(id, out var message))
            {
                return Fault.NotFoundFor("DeadLetterMessage", id).WithCode(ErrorCodes.Messaging.DeadLetterNotFound);
            }

            message.Replayed = true;
            message.ReplayedAt = _timeProvider.GetUtcNow();
        }

        OrderGridDiagnostics.DeadLetterReplayed.Add(1);
        return Result.Success;
    }
}

public interface IEventBus
{
    ValueTask<Result> PublishAsync(IIntegrationEvent integrationEvent, CancellationToken cancellationToken = default);

    IDisposable Subscribe<TEvent>(
        string consumerGroup,
        Func<TEvent, CancellationToken, Task<Result>> handler,
        int maxAttempts = 3,
        TimeSpan? baseRetryDelay = null) where TEvent : IIntegrationEvent;

    Task<Result> ReplayDeadLetterAsync(Guid deadLetterId, CancellationToken cancellationToken = default);
}

public sealed record EventBusOptions(
    int ChannelCapacity = 4096,
    int DefaultMaxAttempts = 3,
    TimeSpan DefaultBaseRetryDelay = default)
{
    public TimeSpan EffectiveBaseRetryDelay => DefaultBaseRetryDelay == default
        ? TimeSpan.FromMilliseconds(25)
        : DefaultBaseRetryDelay;
}

/// <summary>
/// Bounded <see cref="Channel{T}"/>-backed async event bus with consumer groups, backpressure,
/// exponential-backoff retries with jitter, and dead-letter queue routing &amp; replay.
/// </summary>
public sealed class InMemoryEventBus : IEventBus, IAsyncDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly Channel<Envelope> _channel;
    private readonly IDeadLetterQueue _dlq;
    private readonly ILogger<InMemoryEventBus> _logger;
    private readonly EventBusOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly NonBlockingEventStreamHub? _eventStreamHub;
    private readonly Lock _subGate = new();
    private readonly Dictionary<string, List<Subscription>> _subscriptions = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _cts = new();
    private readonly Task _pumpTask;

    public InMemoryEventBus(
        IDeadLetterQueue deadLetterQueue,
        ILogger<InMemoryEventBus> logger,
        EventBusOptions? options = null,
        TimeProvider? timeProvider = null,
        NonBlockingEventStreamHub? eventStreamHub = null)
    {
        _dlq = deadLetterQueue;
        _logger = logger;
        _options = options ?? new EventBusOptions();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _eventStreamHub = eventStreamHub;

        _channel = Channel.CreateBounded<Envelope>(new BoundedChannelOptions(_options.ChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        });

        _pumpTask = Task.Run(() => PumpLoopAsync(_cts.Token));
    }

    public async ValueTask<Result> PublishAsync(IIntegrationEvent integrationEvent, CancellationToken cancellationToken = default)
    {
        var envelope = new Envelope(integrationEvent, TargetConsumerGroup: null);
        try
        {
            await _channel.Writer.WriteAsync(envelope, cancellationToken);
            return Result.Success;
        }
        catch (OperationCanceledException)
        {
            return new CancelledError($"Publishing '{integrationEvent.EventType}' was cancelled.");
        }
        catch (ChannelClosedException)
        {
            return new UnavailableError("Event bus channel is closed.", ErrorCodes.Messaging.QueueFull);
        }
    }

    public IDisposable Subscribe<TEvent>(
        string consumerGroup,
        Func<TEvent, CancellationToken, Task<Result>> handler,
        int maxAttempts = 3,
        TimeSpan? baseRetryDelay = null) where TEvent : IIntegrationEvent
    {
        var eventType = ResolveEventType<TEvent>();
        var sub = new Subscription(
            eventType,
            consumerGroup,
            maxAttempts > 0 ? maxAttempts : _options.DefaultMaxAttempts,
            baseRetryDelay ?? _options.EffectiveBaseRetryDelay,
            async (ev, ct) => await handler((TEvent)ev, ct));

        lock (_subGate)
        {
            if (!_subscriptions.TryGetValue(eventType, out var list))
            {
                list = [];
                _subscriptions[eventType] = list;
            }

            list.Add(sub);
        }

        return new Unsubscriber(this, sub);
    }

    public async Task<Result> ReplayDeadLetterAsync(Guid deadLetterId, CancellationToken cancellationToken = default)
    {
        var lookup = _dlq.GetById(deadLetterId);
        if (lookup.TryGetError(out var notFound))
        {
            return notFound;
        }

        var deadLetter = lookup.GetValue();
        var deserialized = EventTypeRegistry.Deserialize(deadLetter.EventType, deadLetter.PayloadJson);
        if (deserialized.TryGetError(out var parseFault))
        {
            return parseFault;
        }

        var envelope = new Envelope(deserialized.GetValue(), deadLetter.ConsumerGroup);
        await _channel.Writer.WriteAsync(envelope, cancellationToken);
        return _dlq.MarkReplayed(deadLetterId);
    }

    private async Task PumpLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var envelope in _channel.Reader.ReadAllAsync(cancellationToken))
            {
                _eventStreamHub?.Publish(envelope.Event);

                List<Subscription> snapshot;
                lock (_subGate)
                {
                    if (!_subscriptions.TryGetValue(envelope.Event.EventType, out var list) || list.Count == 0)
                    {
                        continue;
                    }

                    snapshot = envelope.TargetConsumerGroup is null
                        ? [.. list]
                        : list.Where(s => string.Equals(s.ConsumerGroup, envelope.TargetConsumerGroup, StringComparison.Ordinal)).ToList();
                }

                foreach (var sub in snapshot)
                {
                    await DispatchToSubscriptionAsync(sub, envelope.Event, cancellationToken);
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Graceful shutdown
        }
    }

    private async Task DispatchToSubscriptionAsync(Subscription sub, IIntegrationEvent integrationEvent, CancellationToken cancellationToken)
    {
        using var correlationScope = CorrelationContext.Push(integrationEvent.CorrelationId);
        using var activity = OrderGridDiagnostics.ActivitySource.StartActivity($"consume {integrationEvent.EventType}", ActivityKind.Consumer);
        activity?.SetTag("messaging.event_type", integrationEvent.EventType);
        activity?.SetTag("messaging.consumer_group", sub.ConsumerGroup);
        activity?.SetTag("ordergrid.correlation_id", integrationEvent.CorrelationId);

        var sw = Stopwatch.StartNew();
        Fault? lastFault = null;
        var attempts = 0;

        for (var attempt = 1; attempt <= sub.MaxAttempts; attempt++)
        {
            attempts = attempt;
            try
            {
                var result = await sub.Handler(integrationEvent, cancellationToken);
                if (result.IsSuccess)
                {
                    sw.Stop();
                    OrderGridDiagnostics.EventHandlingDurationMs.Record(
                        sw.Elapsed.TotalMilliseconds,
                        new KeyValuePair<string, object?>("event_type", integrationEvent.EventType),
                        new KeyValuePair<string, object?>("consumer_group", sub.ConsumerGroup));
                    return;
                }

                lastFault = result.Error;
                if (!lastFault.IsRetryable || attempt == sub.MaxAttempts)
                {
                    break;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                lastFault = UnexpectedError.FromException(ex).WithCode(ErrorCodes.Messaging.PoisonMessage);
                if (attempt == sub.MaxAttempts)
                {
                    break;
                }
            }

            var delay = RetryPolicy.ComputeDelay(attempt, sub.BaseRetryDelay, TimeSpan.FromSeconds(2), useJitter: true);
            await Task.Delay(delay, cancellationToken);
        }

        sw.Stop();
        var fault = lastFault ?? new UnexpectedError("Handler failed without returning a fault.", ErrorCodes.Messaging.PoisonMessage);
        _dlq.Enqueue(new DeadLetterMessage
        {
            Id = Guid.NewGuid(),
            EventType = integrationEvent.EventType,
            ConsumerGroup = sub.ConsumerGroup,
            PayloadJson = JsonSerializer.Serialize(integrationEvent, integrationEvent.GetType(), JsonOptions),
            CorrelationId = integrationEvent.CorrelationId,
            Attempts = attempts,
            ErrorCode = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value,
            ErrorMessage = fault.Message,
            FailedAt = _timeProvider.GetUtcNow()
        });

        _logger.LogError(
            "Event {EventType} ({EventId}) dead-lettered for consumer group '{ConsumerGroup}' after {Attempts} attempt(s): [{Code}] {Message}",
            integrationEvent.EventType, integrationEvent.EventId, sub.ConsumerGroup, attempts, fault.Code, fault.Message);
    }

    private static string ResolveEventType<TEvent>() where TEvent : IIntegrationEvent => typeof(TEvent).Name switch
    {
        nameof(OrderPlaced) => OrderPlaced.TypeName,
        nameof(StockReserved) => StockReserved.TypeName,
        nameof(StockRejected) => StockRejected.TypeName,
        nameof(StockReleased) => StockReleased.TypeName,
        nameof(PaymentAuthorized) => PaymentAuthorized.TypeName,
        nameof(PaymentFailed) => PaymentFailed.TypeName,
        nameof(OrderConfirmed) => OrderConfirmed.TypeName,
        nameof(OrderCancelled) => OrderCancelled.TypeName,
        nameof(NotificationQueued) => NotificationQueued.TypeName,
        var other => throw new InvalidOperationException($"Event type '{other}' is not registered.")
    };

    public async ValueTask DisposeAsync()
    {
        _channel.Writer.TryComplete();
        await _cts.CancelAsync();
        try
        {
            await _pumpTask;
        }
        catch (OperationCanceledException)
        {
            // Expected during shutdown
        }
        _cts.Dispose();
    }

    private sealed record Envelope(IIntegrationEvent Event, string? TargetConsumerGroup);

    private sealed record Subscription(
        string EventType,
        string ConsumerGroup,
        int MaxAttempts,
        TimeSpan BaseRetryDelay,
        Func<IIntegrationEvent, CancellationToken, Task<Result>> Handler);

    private sealed class Unsubscriber(InMemoryEventBus bus, Subscription subscription) : IDisposable
    {
        public void Dispose()
        {
            lock (bus._subGate)
            {
                if (bus._subscriptions.TryGetValue(subscription.EventType, out var list))
                {
                    list.Remove(subscription);
                }
            }
        }
    }
}
