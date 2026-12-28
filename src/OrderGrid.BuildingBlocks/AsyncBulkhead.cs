using BetterErrors;
using OrderGrid.Contracts;

namespace OrderGrid.BuildingBlocks;

public enum BulkheadRejectionMode
{
    RateLimited = 0,
    Unavailable = 1
}

/// <summary>
/// Non-blocking concurrency bulkhead backed by <see cref="SemaphoreSlim"/>.
/// Fails fast with <see cref="RateLimitError"/> or <see cref="UnavailableError"/>
/// when saturated instead of accumulating unbounded wait queues.
/// </summary>
public sealed class AsyncBulkhead : IDisposable
{
    private readonly string _name;
    private readonly SemaphoreSlim _semaphore;
    private readonly BulkheadRejectionMode _rejectionMode;
    private long _acceptedCount;
    private long _rejectedCount;
    private int _inFlightCount;

    public AsyncBulkhead(
        string name,
        int maxConcurrency,
        BulkheadRejectionMode rejectionMode = BulkheadRejectionMode.RateLimited)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxConcurrency, 1);

        _name = name;
        MaxConcurrency = maxConcurrency;
        _rejectionMode = rejectionMode;
        _semaphore = new SemaphoreSlim(maxConcurrency, maxConcurrency);
    }

    public int MaxConcurrency { get; }
    public int AvailableSlots => _semaphore.CurrentCount;
    public int InFlightCount => Volatile.Read(ref _inFlightCount);
    public long AcceptedCount => Interlocked.Read(ref _acceptedCount);
    public long RejectedCount => Interlocked.Read(ref _rejectedCount);

    public async Task<Result<T>> ExecuteAsync<T>(
        Func<CancellationToken, Task<Result<T>>> action,
        CancellationToken cancellationToken = default)
    {
        if (!_semaphore.Wait(0, CancellationToken.None))
        {
            return Reject();
        }

        Interlocked.Increment(ref _acceptedCount);
        Interlocked.Increment(ref _inFlightCount);
        try
        {
            return await action(cancellationToken);
        }
        finally
        {
            Interlocked.Decrement(ref _inFlightCount);
            _semaphore.Release();
        }
    }

    public async Task<Result> ExecuteAsync(
        Func<CancellationToken, Task<Result>> action,
        CancellationToken cancellationToken = default)
    {
        if (!_semaphore.Wait(0, CancellationToken.None))
        {
            return Reject();
        }

        Interlocked.Increment(ref _acceptedCount);
        Interlocked.Increment(ref _inFlightCount);
        try
        {
            return await action(cancellationToken);
        }
        finally
        {
            Interlocked.Decrement(ref _inFlightCount);
            _semaphore.Release();
        }
    }

    private Fault Reject()
    {
        Interlocked.Increment(ref _rejectedCount);
        OrderGridDiagnostics.BulkheadRejected.Add(1, new KeyValuePair<string, object?>("bulkhead", _name));

        var message = $"Bulkhead '{_name}' is saturated ({MaxConcurrency} concurrent operations in flight). Retry shortly.";
        return _rejectionMode == BulkheadRejectionMode.Unavailable
            ? new UnavailableError(message, ErrorCodes.Streaming.Saturated)
                .WithHelp("Back off briefly and retry once downstream capacity frees up.")
            : new RateLimitError(message, ErrorCodes.Streaming.Saturated)
                .WithHelp("Back off briefly and retry once concurrency slots free up.");
    }

    public void Dispose() => _semaphore.Dispose();
}
