using BetterErrors;

namespace OrderGrid.BuildingBlocks;

public enum CircuitState
{
    Closed = 0,
    Open = 1,
    HalfOpen = 2
}

public sealed record CircuitBreakerOptions(
    int FailureThreshold = 3,
    TimeSpan BreakDuration = default)
{
    public TimeSpan EffectiveBreakDuration => BreakDuration == default ? TimeSpan.FromSeconds(15) : BreakDuration;
}

/// <summary>
/// Explicit, lock-guarded circuit breaker returning BetterErrors <see cref="Result{T}"/>
/// with <see cref="UnavailableError"/> instead of throwing exceptions for control flow.
/// </summary>
public sealed class CircuitBreaker
{
    private readonly Lock _gate = new();
    private readonly string _name;
    private readonly int _failureThreshold;
    private readonly TimeSpan _breakDuration;
    private readonly TimeProvider _timeProvider;

    private CircuitState _state = CircuitState.Closed;
    private int _consecutiveFailures;
    private DateTimeOffset? _openedUntil;

    public CircuitBreaker(string name, CircuitBreakerOptions? options = null, TimeProvider? timeProvider = null)
    {
        _name = name;
        var effective = options ?? new CircuitBreakerOptions();
        _failureThreshold = Math.Max(1, effective.FailureThreshold);
        _breakDuration = effective.EffectiveBreakDuration;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public CircuitState State
    {
        get
        {
            lock (_gate)
            {
                if (_state == CircuitState.Open && _openedUntil is { } until && _timeProvider.GetUtcNow() >= until)
                {
                    _state = CircuitState.HalfOpen;
                }

                return _state;
            }
        }
    }

    public int ConsecutiveFailures
    {
        get
        {
            lock (_gate)
            {
                return _consecutiveFailures;
            }
        }
    }

    public async Task<Result<T>> ExecuteAsync<T>(
        Func<CancellationToken, Task<Result<T>>> action,
        CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            if (_state == CircuitState.Open)
            {
                if (_openedUntil is { } until && _timeProvider.GetUtcNow() >= until)
                {
                    _state = CircuitState.HalfOpen;
                }
                else
                {
                    var remaining = _openedUntil.HasValue
                        ? Math.Max(1, (int)(_openedUntil.Value - _timeProvider.GetUtcNow()).TotalSeconds)
                        : (int)_breakDuration.TotalSeconds;

                    return new UnavailableError(
                        $"Circuit breaker '{_name}' is open. Retry in {remaining}s.")
                        .WithHelp("Wait for the downstream dependency to recover before retrying.");
                }
            }
        }

        var result = await action(cancellationToken);

        lock (_gate)
        {
            if (result.IsSuccess)
            {
                _consecutiveFailures = 0;
                _state = CircuitState.Closed;
                _openedUntil = null;
                return result;
            }

            if (result.TryGetError(out var fault) && fault.IsRetryable)
            {
                _consecutiveFailures++;
                if (_state == CircuitState.HalfOpen || _consecutiveFailures >= _failureThreshold)
                {
                    _state = CircuitState.Open;
                    _openedUntil = _timeProvider.GetUtcNow().Add(_breakDuration);
                }
            }
            else if (_state == CircuitState.HalfOpen)
            {
                // Non-retryable domain error still proves the downstream is responsive.
                _consecutiveFailures = 0;
                _state = CircuitState.Closed;
                _openedUntil = null;
            }
        }

        return result;
    }

    public void Reset()
    {
        lock (_gate)
        {
            _state = CircuitState.Closed;
            _consecutiveFailures = 0;
            _openedUntil = null;
        }
    }
}

public sealed record RetryOptions(
    int MaxAttempts = 3,
    TimeSpan BaseDelay = default,
    TimeSpan MaxDelay = default,
    bool UseJitter = true)
{
    public TimeSpan EffectiveBaseDelay => BaseDelay == default ? TimeSpan.FromMilliseconds(50) : BaseDelay;
    public TimeSpan EffectiveMaxDelay => MaxDelay == default ? TimeSpan.FromSeconds(2) : MaxDelay;
}

/// <summary>
/// Explicit exponential-backoff retry policy operating strictly on <see cref="Result{T}"/>
/// and <see cref="Fault.IsRetryable"/>.
/// </summary>
public static class RetryPolicy
{
    public static async Task<Result<T>> ExecuteAsync<T>(
        Func<int, CancellationToken, Task<Result<T>>> operation,
        RetryOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var opts = options ?? new RetryOptions();
        var maxAttempts = Math.Max(1, opts.MaxAttempts);
        Result<T> last = new UnexpectedError("Retry loop completed without executing an attempt.");

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return new CancelledError("Operation cancelled before retry attempt.");
            }

            last = await operation(attempt, cancellationToken);
            if (last.IsSuccess)
            {
                return last;
            }

            if (!last.TryGetError(out var fault) || !fault.IsRetryable || attempt == maxAttempts)
            {
                return last;
            }

            var delay = ComputeDelay(attempt, opts.EffectiveBaseDelay, opts.EffectiveMaxDelay, opts.UseJitter);
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, cancellationToken);
            }
        }

        return last;
    }

    public static async Task<Result> ExecuteAsync(
        Func<int, CancellationToken, Task<Result>> operation,
        RetryOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        var opts = options ?? new RetryOptions();
        var maxAttempts = Math.Max(1, opts.MaxAttempts);
        Result last = new UnexpectedError("Retry loop completed without executing an attempt.");

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return new CancelledError("Operation cancelled before retry attempt.");
            }

            last = await operation(attempt, cancellationToken);
            if (last.IsSuccess)
            {
                return last;
            }

            if (!last.TryGetError(out var fault) || !fault.IsRetryable || attempt == maxAttempts)
            {
                return last;
            }

            var delay = ComputeDelay(attempt, opts.EffectiveBaseDelay, opts.EffectiveMaxDelay, opts.UseJitter);
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay, cancellationToken);
            }
        }

        return last;
    }

    public static TimeSpan ComputeDelay(int attempt, TimeSpan baseDelay, TimeSpan maxDelay, bool useJitter)
    {
        var exp = Math.Pow(2, Math.Max(0, attempt - 1));
        var rawMs = Math.Min(maxDelay.TotalMilliseconds, baseDelay.TotalMilliseconds * exp);
        if (useJitter)
        {
            var factor = 0.5 + (Random.Shared.NextDouble() * 0.5);
            rawMs *= factor;
        }

        return TimeSpan.FromMilliseconds(Math.Max(0, rawMs));
    }
}
