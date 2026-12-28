using BetterErrors;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class NonBlockingStreamingAndBulkheadTests
{
    [Fact]
    public void EventStreamHub_SlowSubscriberDropsOldestWithoutBlockingProducerOrHealthySubscriber()
    {
        var hub = new NonBlockingEventStreamHub(new EventStreamOptions(DefaultSubscriberCapacity: 2));

        using var slowSub = hub.Subscribe(subscriberCapacity: 2);
        using var fastSub = hub.Subscribe(subscriberCapacity: 32);

        for (var i = 1; i <= 10; i++)
        {
            hub.Publish(new StreamEventEnvelope(
                Guid.NewGuid(),
                OrderPlaced.TypeName,
                $"corr-{i}",
                DateTimeOffset.UtcNow,
                $$"""{"seq":{{i}}}"""));
        }

        var metricsAfterPublish = hub.GetMetrics();
        Assert.Equal(2, metricsAfterPublish.ActiveSubscribers);
        Assert.Equal(10, metricsAfterPublish.PublishedCount);
        Assert.Equal(8, metricsAfterPublish.DroppedCount); // Slow sub capacity 2 dropped oldest 8!

        // Slow subscriber retains the 2 newest events (9 and 10)
        var slowReceived = new List<StreamEventEnvelope>();
        while (slowSub.TryRead(out var env))
        {
            slowReceived.Add(env!);
        }
        Assert.Equal(2, slowReceived.Count);
        Assert.Equal("corr-9", slowReceived[0].CorrelationId);
        Assert.Equal("corr-10", slowReceived[1].CorrelationId);

        // Fast subscriber received all 10 events cleanly
        var fastReceived = new List<StreamEventEnvelope>();
        while (fastSub.TryRead(out var env))
        {
            fastReceived.Add(env!);
        }
        Assert.Equal(10, fastReceived.Count);
        Assert.Equal(12, hub.GetMetrics().DeliveredCount);
    }

    [Fact]
    public void EventStreamHub_EventTypeFilterDeliversOnlyMatchingEvents()
    {
        var hub = new NonBlockingEventStreamHub();
        using var sub = hub.Subscribe(eventTypeFilter: OrderConfirmed.TypeName);

        hub.Publish(new StreamEventEnvelope(Guid.NewGuid(), OrderPlaced.TypeName, "c1", DateTimeOffset.UtcNow, "{}"));
        hub.Publish(new StreamEventEnvelope(Guid.NewGuid(), OrderConfirmed.TypeName, "c2", DateTimeOffset.UtcNow, "{}"));

        Assert.True(sub.TryRead(out var env));
        Assert.Equal(OrderConfirmed.TypeName, env!.EventType);
        Assert.Equal("c2", env.CorrelationId);
        Assert.False(sub.TryRead(out _));
    }

    [Fact]
    public async Task AsyncBulkhead_FastFailsWhenSaturatedAndReleasesSlotsOnCompletion()
    {
        using var bulkhead = new AsyncBulkhead("search-test", maxConcurrency: 2, BulkheadRejectionMode.RateLimited);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var t1 = bulkhead.ExecuteAsync<int>(async _ =>
        {
            await gate.Task;
            return 1;
        });
        var t2 = bulkhead.ExecuteAsync<int>(async _ =>
        {
            await gate.Task;
            return 2;
        });

        // 3rd call must fail fast immediately with RateLimitError
        var saturated = await bulkhead.ExecuteAsync<int>(_ => Task.FromResult<Result<int>>(3));
        Assert.True(saturated.IsFailure);
        Assert.IsType<RateLimitError>(saturated.Error);
        Assert.Equal(ErrorCodes.Streaming.Saturated, saturated.Error.Code);
        Assert.Equal(1, bulkhead.RejectedCount);
        Assert.Equal(0, bulkhead.AvailableSlots);

        gate.SetResult();
        Assert.Equal(1, (await t1).GetValue());
        Assert.Equal(2, (await t2).GetValue());
        Assert.Equal(2, bulkhead.AvailableSlots);
        Assert.Equal(0, bulkhead.InFlightCount);

        // Slot released -> next call succeeds
        var afterRelease = await bulkhead.ExecuteAsync<int>(_ => Task.FromResult<Result<int>>(42));
        Assert.True(afterRelease.IsSuccess);
        Assert.Equal(42, afterRelease.GetValue());
    }

    [Fact]
    public async Task AsyncBulkhead_UnavailableMode_ReturnsUnavailableErrorAndReleasesOnException()
    {
        using var bulkhead = new AsyncBulkhead("unavail-test", maxConcurrency: 1, BulkheadRejectionMode.Unavailable);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var inFlight = bulkhead.ExecuteAsync<string>(async _ =>
        {
            await gate.Task;
            throw new InvalidOperationException("boom");
        });

        var rejected = await bulkhead.ExecuteAsync<string>(_ => Task.FromResult<Result<string>>("ok"));
        Assert.IsType<UnavailableError>(rejected.Error);
        Assert.Equal(ErrorCodes.Streaming.Saturated, rejected.Error.Code);

        gate.SetResult();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await inFlight);
        Assert.Equal(1, bulkhead.AvailableSlots);
    }
}
