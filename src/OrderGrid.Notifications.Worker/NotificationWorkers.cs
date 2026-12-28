using BetterErrors;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Notifications.Worker;

/// <summary>
/// Tracks outgoing notification deliveries and supports deterministic failure injection
/// to exercise retry/backoff and Dead-Letter Queue replay flows.
/// </summary>
public sealed class NotificationDispatcher
{
    private readonly Lock _gate = new();
    private readonly List<NotificationRecordResponse> _records = [];
    private readonly HashSet<Guid> _poisonOrders = [];
    private readonly Dictionary<string, int> _attemptCounts = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<NotificationDispatcher> _logger;

    public NotificationDispatcher(TimeProvider timeProvider, ILogger<NotificationDispatcher> logger)
    {
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public void MarkOrderAsPoison(Guid orderId)
    {
        lock (_gate)
        {
            _poisonOrders.Add(orderId);
        }
    }

    public void ClearPoisonOrder(Guid orderId)
    {
        lock (_gate)
        {
            _poisonOrders.Remove(orderId);
        }
    }

    public Result<NotificationRecordResponse> Deliver(
        Guid orderId,
        string recipient,
        string template,
        string channel = "email")
    {
        var key = $"{orderId}:{template}:{channel}";
        var now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            _attemptCounts.TryGetValue(key, out var attempts);
            attempts++;
            _attemptCounts[key] = attempts;

            if (_poisonOrders.Contains(orderId))
            {
                var failed = new NotificationRecordResponse(
                    Guid.NewGuid(), orderId, channel, template, recipient,
                    "Failed", attempts, "SMTP relay rejected poison recipient payload.", now, now);
                _records.Add(failed);

                return new DependencyError(
                    $"Failed to deliver '{template}' notification for order '{orderId}' (attempt {attempts}).",
                    ErrorCodes.Notifications.DeliveryFailed)
                    .WithHelp("Inspect and clear the poison condition, then replay the message from the DLQ.");
            }

            var sent = new NotificationRecordResponse(
                Guid.NewGuid(), orderId, channel, template, recipient,
                "Sent", attempts, null, now, now);
            _records.Add(sent);

            _logger.LogInformation("Notification sent: {Template} -> {Recipient} (order {OrderId}, attempt {Attempts})",
                template, recipient, orderId, attempts);
            return sent;
        }
    }

    public IReadOnlyList<NotificationRecordResponse> List()
    {
        lock (_gate)
        {
            return _records.OrderByDescending(r => r.CreatedAt).ToList();
        }
    }

    public IReadOnlyList<NotificationRecordResponse> ListByOrder(Guid orderId)
    {
        lock (_gate)
        {
            return _records.Where(r => r.OrderId == orderId).OrderByDescending(r => r.CreatedAt).ToList();
        }
    }
}

public sealed class NotificationsEventWorker(
    NotificationDispatcher dispatcher,
    IEventBus eventBus) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var s1 = eventBus.Subscribe<OrderConfirmed>("notifications-worker", HandleOrderConfirmedAsync, maxAttempts: 2);
        using var s2 = eventBus.Subscribe<OrderCancelled>("notifications-worker", HandleOrderCancelledAsync, maxAttempts: 2);
        using var s3 = eventBus.Subscribe<NotificationQueued>("notifications-worker", HandleNotificationQueuedAsync, maxAttempts: 2);

        try
        {
            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Clean shutdown
        }
    }

    public Task<Result> HandleOrderConfirmedAsync(OrderConfirmed ev, CancellationToken cancellationToken)
        => Task.FromResult(dispatcher.Deliver(ev.OrderId, ev.CustomerId, "order-confirmed").ToResult());

    public Task<Result> HandleOrderCancelledAsync(OrderCancelled ev, CancellationToken cancellationToken)
        => Task.FromResult(dispatcher.Deliver(ev.OrderId, ev.CustomerId, "order-cancelled").ToResult());

    public Task<Result> HandleNotificationQueuedAsync(NotificationQueued ev, CancellationToken cancellationToken)
        => Task.FromResult(dispatcher.Deliver(ev.OrderId, ev.Recipient, ev.Template, ev.Channel).ToResult());
}
