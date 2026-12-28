using System.Text.Json;
using BetterErrors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.Contracts;

namespace OrderGrid.BuildingBlocks;

public enum OutboxStatus
{
    Pending = 0,
    Published = 1,
    DeadLettered = 2
}

public sealed class OutboxMessage
{
    public required Guid Id { get; init; }
    public required string EventType { get; init; }
    public required string PayloadJson { get; init; }
    public required string CorrelationId { get; init; }
    public required DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset NextAttemptAt { get; set; }
    public DateTimeOffset? PublishedAt { get; set; }
    public OutboxStatus Status { get; set; } = OutboxStatus.Pending;
    public int Attempts { get; set; }
    public string? LastErrorCode { get; set; }
    public string? LastErrorMessage { get; set; }
}

public sealed record OutboxOptions(
    int BatchSize = 50,
    int MaxAttempts = 4,
    TimeSpan PollInterval = default,
    TimeSpan BaseRetryDelay = default)
{
    public TimeSpan EffectivePollInterval => PollInterval == default ? TimeSpan.FromMilliseconds(25) : PollInterval;
    public TimeSpan EffectiveBaseRetryDelay => BaseRetryDelay == default ? TimeSpan.FromMilliseconds(40) : BaseRetryDelay;
}

public interface IOutboxStore
{
    void Enqueue<TEvent>(TEvent integrationEvent) where TEvent : IIntegrationEvent;
    IReadOnlyList<OutboxMessage> GetDueBatch(int batchSize, DateTimeOffset now);
    void MarkPublished(Guid messageId, DateTimeOffset publishedAt);
    void MarkRetry(Guid messageId, int attempts, DateTimeOffset nextAttemptAt, Fault fault);
    void MarkDeadLettered(Guid messageId, int attempts, Fault fault);
    OutboxSnapshot GetSnapshot();
    IReadOnlyList<OutboxMessage> GetAll();
}

/// <summary>
/// Thread-safe transactional outbox store (swap with EF Core / Postgres in production).
/// </summary>
public sealed class InMemoryOutboxStore : IOutboxStore
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, OutboxMessage> _messages = [];
    private readonly TimeProvider _timeProvider;

    public InMemoryOutboxStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public void Enqueue<TEvent>(TEvent integrationEvent) where TEvent : IIntegrationEvent
    {
        var now = _timeProvider.GetUtcNow();
        var message = new OutboxMessage
        {
            Id = integrationEvent.EventId,
            EventType = integrationEvent.EventType,
            PayloadJson = JsonSerializer.Serialize(integrationEvent, integrationEvent.GetType(), JsonOptions),
            CorrelationId = integrationEvent.CorrelationId,
            CreatedAt = now,
            NextAttemptAt = now,
            Status = OutboxStatus.Pending
        };

        lock (_gate)
        {
            _messages[message.Id] = message;
        }
    }

    public IReadOnlyList<OutboxMessage> GetDueBatch(int batchSize, DateTimeOffset now)
    {
        lock (_gate)
        {
            return _messages.Values
                .Where(m => m.Status == OutboxStatus.Pending && m.NextAttemptAt <= now)
                .OrderBy(m => m.CreatedAt)
                .Take(batchSize)
                .ToList();
        }
    }

    public void MarkPublished(Guid messageId, DateTimeOffset publishedAt)
    {
        lock (_gate)
        {
            if (_messages.TryGetValue(messageId, out var message))
            {
                message.Status = OutboxStatus.Published;
                message.PublishedAt = publishedAt;
                message.Attempts++;
                OrderGridDiagnostics.OutboxPublished.Add(1);
            }
        }
    }

    public void MarkRetry(Guid messageId, int attempts, DateTimeOffset nextAttemptAt, Fault fault)
    {
        lock (_gate)
        {
            if (_messages.TryGetValue(messageId, out var message))
            {
                message.Attempts = attempts;
                message.NextAttemptAt = nextAttemptAt;
                message.LastErrorCode = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value;
                message.LastErrorMessage = fault.Message;
                OrderGridDiagnostics.OutboxRetries.Add(1);
            }
        }
    }

    public void MarkDeadLettered(Guid messageId, int attempts, Fault fault)
    {
        lock (_gate)
        {
            if (_messages.TryGetValue(messageId, out var message))
            {
                message.Status = OutboxStatus.DeadLettered;
                message.Attempts = attempts;
                message.LastErrorCode = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value;
                message.LastErrorMessage = fault.Message;
            }
        }
    }

    public OutboxSnapshot GetSnapshot()
    {
        lock (_gate)
        {
            var pending = 0;
            var published = 0;
            var deadLettered = 0;
            foreach (var message in _messages.Values)
            {
                switch (message.Status)
                {
                    case OutboxStatus.Pending: pending++; break;
                    case OutboxStatus.Published: published++; break;
                    case OutboxStatus.DeadLettered: deadLettered++; break;
                }
            }

            return new OutboxSnapshot(pending, published, deadLettered);
        }
    }

    public IReadOnlyList<OutboxMessage> GetAll()
    {
        lock (_gate)
        {
            return _messages.Values.OrderBy(m => m.CreatedAt).ToList();
        }
    }
}

/// <summary>
/// Maps event type strings back to CLR integration event types for outbox &amp; DLQ deserialization.
/// </summary>
public static class EventTypeRegistry
{
    private static readonly Dictionary<string, Type> Map = new(StringComparer.Ordinal)
    {
        [OrderPlaced.TypeName] = typeof(OrderPlaced),
        [StockReserved.TypeName] = typeof(StockReserved),
        [StockRejected.TypeName] = typeof(StockRejected),
        [StockReleased.TypeName] = typeof(StockReleased),
        [PaymentAuthorized.TypeName] = typeof(PaymentAuthorized),
        [PaymentFailed.TypeName] = typeof(PaymentFailed),
        [OrderConfirmed.TypeName] = typeof(OrderConfirmed),
        [OrderCancelled.TypeName] = typeof(OrderCancelled),
        [NotificationQueued.TypeName] = typeof(NotificationQueued)
    };

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static Result<IIntegrationEvent> Deserialize(string eventType, string payloadJson)
    {
        if (!Map.TryGetValue(eventType, out var clrType))
        {
            return Fault.Validation("eventType", $"Unknown integration event type '{eventType}'.")
                .WithCode(ErrorCodes.Messaging.SerializationFailed);
        }

        return Result.Try(
            () => (IIntegrationEvent)(JsonSerializer.Deserialize(payloadJson, clrType, JsonOptions)
                ?? throw new InvalidOperationException("Deserialized event was null.")),
            ex => Fault.Unprocessable($"Failed to deserialize '{eventType}': {ex.Message}")
                .WithCode(ErrorCodes.Messaging.SerializationFailed));
    }
}

/// <summary>
/// Background relay polling <see cref="IOutboxStore"/> in batches, publishing to <see cref="IEventBus"/>,
/// applying exponential backoff on transient faults, and dead-lettering poison messages.
/// </summary>
public sealed class OutboxDispatcherService(
    IOutboxStore outboxStore,
    IEventBus eventBus,
    IDeadLetterQueue deadLetterQueue,
    ILogger<OutboxDispatcherService> logger,
    OutboxOptions? options = null,
    TimeProvider? timeProvider = null) : BackgroundService
{
    private readonly OutboxOptions _options = options ?? new OutboxOptions();
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    public async Task<int> DispatchOnceAsync(CancellationToken cancellationToken = default)
    {
        var now = _timeProvider.GetUtcNow();
        var batch = outboxStore.GetDueBatch(_options.BatchSize, now);
        var processed = 0;

        foreach (var message in batch)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            processed++;
            var nextAttempt = message.Attempts + 1;
            var deserialized = EventTypeRegistry.Deserialize(message.EventType, message.PayloadJson);

            if (deserialized.TryGetError(out var deserializeFault))
            {
                DeadLetter(message, nextAttempt, deserializeFault);
                continue;
            }

            var publishResult = await eventBus.PublishAsync(deserialized.GetValue(), cancellationToken);
            if (publishResult.IsSuccess)
            {
                outboxStore.MarkPublished(message.Id, _timeProvider.GetUtcNow());
                continue;
            }

            var publishFault = publishResult.Error;
            if (!publishFault.IsRetryable || nextAttempt >= _options.MaxAttempts)
            {
                DeadLetter(message, nextAttempt, publishFault);
            }
            else
            {
                var delay = RetryPolicy.ComputeDelay(
                    nextAttempt,
                    _options.EffectiveBaseRetryDelay,
                    TimeSpan.FromSeconds(5),
                    useJitter: true);
                outboxStore.MarkRetry(message.Id, nextAttempt, _timeProvider.GetUtcNow().Add(delay), publishFault);
                logger.LogWarning(
                    "Outbox message {MessageId} ({EventType}) failed attempt {Attempt}/{MaxAttempts}: [{Code}] {Message}",
                    message.Id, message.EventType, nextAttempt, _options.MaxAttempts, publishFault.Code, publishFault.Message);
            }
        }

        return processed;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DispatchOnceAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Unexpected error in outbox dispatch loop.");
            }

            await Task.Delay(_options.EffectivePollInterval, stoppingToken);
        }
    }

    private void DeadLetter(OutboxMessage message, int attempts, Fault fault)
    {
        outboxStore.MarkDeadLettered(message.Id, attempts, fault);
        deadLetterQueue.Enqueue(new DeadLetterMessage
        {
            Id = Guid.NewGuid(),
            EventType = message.EventType,
            ConsumerGroup = "outbox-dispatcher",
            PayloadJson = message.PayloadJson,
            CorrelationId = message.CorrelationId,
            Attempts = attempts,
            ErrorCode = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value,
            ErrorMessage = fault.Message,
            FailedAt = _timeProvider.GetUtcNow()
        });
        logger.LogError(
            "Outbox message {MessageId} ({EventType}) dead-lettered after {Attempts} attempt(s): [{Code}] {Message}",
            message.Id, message.EventType, attempts, fault.Code, fault.Message);
    }
}
