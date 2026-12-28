using System.Collections.Concurrent;
using System.Text.Json;
using BetterErrors;
using Microsoft.AspNetCore.Http;
using OrderGrid.Contracts;

namespace OrderGrid.BuildingBlocks;

public static class IdempotencyConstants
{
    public const string HeaderName = "Idempotency-Key";
}

public sealed record IdempotencyRecord(
    string Key,
    int StatusCode,
    string ContentType,
    string PayloadJson,
    DateTimeOffset CompletedAt);

public interface IIdempotencyStore
{
    Result<IdempotencyAcquireResult> TryBegin(string key, TimeSpan? ttl = null);
    void Complete(string key, int statusCode, string contentType, string payloadJson);
    void Abandon(string key);
    bool TryGetCompleted(string key, out IdempotencyRecord? record);
}

public sealed record IdempotencyAcquireResult(
    bool IsReplay,
    IdempotencyRecord? CompletedRecord);

/// <summary>
/// Thread-safe in-memory idempotency store supporting duplicate replay and in-flight conflict detection.
/// </summary>
public sealed class InMemoryIdempotencyStore : IIdempotencyStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private readonly TimeProvider _timeProvider;

    public InMemoryIdempotencyStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public Result<IdempotencyAcquireResult> TryBegin(string key, TimeSpan? ttl = null)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return Fault.Validation("Idempotency-Key", "Idempotency-Key header cannot be empty.")
                .WithCode(ErrorCodes.Orders.ValidationFailed);
        }

        var normalizedKey = key.Trim();
        var now = _timeProvider.GetUtcNow();
        var lifetime = ttl ?? TimeSpan.FromHours(24);

        lock (_gate)
        {
            if (_entries.TryGetValue(normalizedKey, out var existing))
            {
                if (existing.ExpiresAt <= now)
                {
                    _entries.Remove(normalizedKey);
                }
                else if (existing.IsCompleted && existing.Record is not null)
                {
                    return new IdempotencyAcquireResult(IsReplay: true, CompletedRecord: existing.Record);
                }
                else
                {
                    return new ConflictError(
                        $"A request with Idempotency-Key '{normalizedKey}' is already being processed.",
                        ErrorCodes.Orders.IdempotencyInProgress)
                        .WithHelp("Retry after the in-flight request completes or supply a new Idempotency-Key.");
                }
            }

            _entries[normalizedKey] = new Entry
            {
                ExpiresAt = now.Add(lifetime),
                IsCompleted = false
            };

            return new IdempotencyAcquireResult(IsReplay: false, CompletedRecord: null);
        }
    }

    public void Complete(string key, int statusCode, string contentType, string payloadJson)
    {
        var normalizedKey = key.Trim();
        var now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            var record = new IdempotencyRecord(normalizedKey, statusCode, contentType, payloadJson, now);
            if (_entries.TryGetValue(normalizedKey, out var existing))
            {
                existing.IsCompleted = true;
                existing.Record = record;
            }
            else
            {
                _entries[normalizedKey] = new Entry
                {
                    ExpiresAt = now.AddHours(24),
                    IsCompleted = true,
                    Record = record
                };
            }
        }
    }

    public void Abandon(string key)
    {
        var normalizedKey = key.Trim();
        lock (_gate)
        {
            if (_entries.TryGetValue(normalizedKey, out var existing) && !existing.IsCompleted)
            {
                _entries.Remove(normalizedKey);
            }
        }
    }

    public bool TryGetCompleted(string key, out IdempotencyRecord? record)
    {
        lock (_gate)
        {
            if (_entries.TryGetValue(key.Trim(), out var existing)
                && existing.IsCompleted
                && existing.ExpiresAt > _timeProvider.GetUtcNow())
            {
                record = existing.Record;
                return record is not null;
            }
        }

        record = null;
        return false;
    }

    private sealed class Entry
    {
        public required DateTimeOffset ExpiresAt { get; init; }
        public bool IsCompleted { get; set; }
        public IdempotencyRecord? Record { get; set; }
    }
}

/// <summary>
/// Minimal API endpoint filter enforcing <c>Idempotency-Key</c> replay &amp; in-flight conflict protection.
/// </summary>
public sealed class IdempotencyEndpointFilter(IIdempotencyStore store, string scopePrefix = "http") : IEndpointFilter
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var httpContext = context.HttpContext;
        var rawKey = httpContext.Request.Headers[IdempotencyConstants.HeaderName].FirstOrDefault();

        if (string.IsNullOrWhiteSpace(rawKey))
        {
            return await next(context);
        }

        var scopedKey = $"{scopePrefix}:{httpContext.Request.Path}:{rawKey.Trim()}";
        var acquire = store.TryBegin(scopedKey);

        if (acquire.TryGetError(out var conflict))
        {
            return conflict.ToProblemResult(httpContext);
        }

        var acquireValue = acquire.GetValue();
        if (acquireValue.IsReplay && acquireValue.CompletedRecord is { } cached)
        {
            httpContext.Response.Headers["X-Idempotency-Replay"] = "true";
            return Results.Content(cached.PayloadJson, cached.ContentType, statusCode: cached.StatusCode);
        }

        try
        {
            var result = await next(context);

            if (result is IStatusCodeHttpResult { StatusCode: >= 200 and < 300 } statusResult)
            {
                var statusCode = statusResult.StatusCode ?? StatusCodes.Status200OK;
                object? value = result is IValueHttpResult valueResult ? valueResult.Value : null;
                var json = value is null ? "" : JsonSerializer.Serialize(value, JsonOptions);
                store.Complete(scopedKey, statusCode, "application/json", json);
            }
            else
            {
                // Do not cache non-2xx responses so callers can fix & retry with the same key.
                store.Abandon(scopedKey);
            }

            return result;
        }
        catch
        {
            store.Abandon(scopedKey);
            throw;
        }
    }
}
