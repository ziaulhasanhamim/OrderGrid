using BetterErrors;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging.Abstractions;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class BuildingBlocksTests
{
    [Fact]
    public void FaultToProblemDetails_MapsStatusCodeExtensionsAndValidationErrors()
    {
        var context = new DefaultHttpContext();
        context.Request.Path = "/api/v1/orders";
        context.Items[CorrelationConstants.HttpContextItemKey] = "corr-pd-1";

        var fault = new ValidationError(
            "Order validation failed.",
            [new FieldError("items", "At least one item required.", ErrorCodes.Orders.EmptyItems)],
            ErrorCodes.Orders.ValidationFailed)
            .WithHelp("Add an item to the order.");

        var problem = fault.ToProblemDetails(context);

        Assert.Equal(StatusCodes.Status400BadRequest, problem.Status);
        Assert.Equal("/api/v1/orders", problem.Instance);
        Assert.Equal("Orders.ValidationFailed", problem.Extensions["code"]);
        Assert.Equal("Validation", problem.Extensions["category"]);
        Assert.Equal(false, problem.Extensions["retryable"]);
        Assert.Equal("Add an item to the order.", problem.Extensions["help"]);
        Assert.Equal("corr-pd-1", problem.Extensions["correlationId"]);
        Assert.True(problem.Extensions.ContainsKey("errors"));
    }

    [Fact]
    public void AggregateErrorToProblemDetails_FlattensNestedErrors()
    {
        var inner1 = new NotFoundError("Missing SKU A", ErrorCodes.Inventory.SkuNotFound);
        var inner2 = new ConflictError("Short SKU B", ErrorCodes.Inventory.InsufficientStock);
        var nested = new AggregateError([inner1]);
        var root = new AggregateError([nested, inner2], ErrorCodes.Inventory.InsufficientStock);

        var problem = root.ToProblemDetails();

        Assert.Equal(StatusCodes.Status400BadRequest, problem.Status);
        Assert.Equal("Aggregate", problem.Extensions["category"]);
        Assert.NotNull(problem.Extensions["errors"]);
    }

    [Fact]
    public void IdempotencyStore_HandlesBeginCompleteReplayAndInFlightConflict()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var store = new InMemoryIdempotencyStore(clock);

        var first = store.TryBegin("orders:key-1");
        Assert.True(first.IsSuccess);
        Assert.False(first.GetValue().IsReplay);

        // Concurrent duplicate while still in progress -> ConflictError
        var inFlight = store.TryBegin("orders:key-1");
        Assert.True(inFlight.IsFailure);
        Assert.IsType<ConflictError>(inFlight.Error);
        Assert.Equal(ErrorCodes.Orders.IdempotencyInProgress, inFlight.Error.Code);

        // Complete -> subsequent calls replay cached result
        store.Complete("orders:key-1", 201, "application/json", "{\"id\":\"123\"}");
        var replay = store.TryBegin("orders:key-1");
        Assert.True(replay.IsSuccess);
        Assert.True(replay.GetValue().IsReplay);
        Assert.Equal("{\"id\":\"123\"}", replay.GetValue().CompletedRecord?.PayloadJson);

        // After TTL expires, key may be used fresh again
        clock.Advance(TimeSpan.FromHours(25));
        var fresh = store.TryBegin("orders:key-1");
        Assert.True(fresh.IsSuccess);
        Assert.False(fresh.GetValue().IsReplay);
    }

    [Fact]
    public async Task CircuitBreaker_OpensAfterThresholdTransitionsHalfOpenThenCloses()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var breaker = new CircuitBreaker(
            "test-dep",
            new CircuitBreakerOptions(FailureThreshold: 2, BreakDuration: TimeSpan.FromSeconds(10)),
            clock);

        var fail1 = await breaker.ExecuteAsync<string>(_ =>
            Task.FromResult<Result<string>>(new UnavailableError("down")));
        var fail2 = await breaker.ExecuteAsync<string>(_ =>
            Task.FromResult<Result<string>>(new TimeoutError("timeout")));

        Assert.True(fail1.IsFailure);
        Assert.True(fail2.IsFailure);
        Assert.Equal(CircuitState.Open, breaker.State);

        // Fast-fail while open without invoking delegate
        var invoked = false;
        var openFail = await breaker.ExecuteAsync<string>(_ =>
        {
            invoked = true;
            return Task.FromResult<Result<string>>("ok");
        });
        Assert.False(invoked);
        Assert.IsType<UnavailableError>(openFail.Error);

        // Advance past break duration -> half-open probe succeeds -> closed
        clock.Advance(TimeSpan.FromSeconds(11));
        Assert.Equal(CircuitState.HalfOpen, breaker.State);

        var recovered = await breaker.ExecuteAsync<string>(_ =>
            Task.FromResult<Result<string>>("recovered"));
        Assert.True(recovered.IsSuccess);
        Assert.Equal("recovered", recovered.GetValue());
        Assert.Equal(CircuitState.Closed, breaker.State);
    }

    [Fact]
    public async Task OutboxDispatcher_RetriesTransientFailuresAndDeadLettersAfterMaxAttempts()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UtcNow);
        var outbox = new InMemoryOutboxStore(clock);
        var dlq = new InMemoryDeadLetterQueue(clock);
        var failingBus = new AlwaysFailingEventBus(new UnavailableError("bus offline"));

        var dispatcher = new OutboxDispatcherService(
            outbox,
            failingBus,
            dlq,
            NullLogger<OutboxDispatcherService>.Instance,
            new OutboxOptions(BatchSize: 10, MaxAttempts: 2, BaseRetryDelay: TimeSpan.Zero),
            clock);

        outbox.Enqueue(new OrderCancelled(
            Guid.NewGuid(), clock.GetUtcNow(), "corr-ob", Guid.NewGuid(), "cust-1", "test", null));

        // Attempt 1 -> scheduled for retry
        Assert.Equal(1, await dispatcher.DispatchOnceAsync());
        Assert.Equal(1, outbox.GetSnapshot().PendingCount);
        Assert.Equal(0, dlq.ActiveCount);

        // Advance clock past backoff window -> attempt 2 -> dead-lettered
        clock.Advance(TimeSpan.FromSeconds(10));
        Assert.Equal(1, await dispatcher.DispatchOnceAsync());
        Assert.Equal(0, outbox.GetSnapshot().PendingCount);
        Assert.Equal(1, outbox.GetSnapshot().DeadLetteredCount);
        Assert.Equal(1, dlq.ActiveCount);
    }

    private sealed class AlwaysFailingEventBus(Fault fault) : IEventBus
    {
        public ValueTask<Result> PublishAsync(IIntegrationEvent integrationEvent, CancellationToken cancellationToken = default)
            => ValueTask.FromResult<Result>(fault);

        public IDisposable Subscribe<TEvent>(
            string consumerGroup,
            Func<TEvent, CancellationToken, Task<Result>> handler,
            int maxAttempts = 3,
            TimeSpan? baseRetryDelay = null) where TEvent : IIntegrationEvent
            => new NoopDisposable();

        public Task<Result> ReplayDeadLetterAsync(Guid deadLetterId, CancellationToken cancellationToken = default)
            => Task.FromResult<Result>(fault);

        private sealed class NoopDisposable : IDisposable { public void Dispose() { } }
    }
}
