using System.Diagnostics;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace OrderGrid.BuildingBlocks;

public static class CorrelationConstants
{
    public const string HeaderName = "X-Correlation-Id";
    public const string HttpContextItemKey = "OrderGrid.CorrelationId";
}

/// <summary>
/// Ambient correlation ID context shared across async flows, HTTP requests, and bus messages.
/// </summary>
public static class CorrelationContext
{
    private static readonly AsyncLocal<string?> CurrentId = new();

    public static string? Current
    {
        get => CurrentId.Value;
        set => CurrentId.Value = value;
    }

    public static string GetOrCreate()
    {
        if (!string.IsNullOrWhiteSpace(CurrentId.Value))
        {
            return CurrentId.Value;
        }

        var generated = Guid.NewGuid().ToString("N");
        CurrentId.Value = generated;
        return generated;
    }

    public static IDisposable Push(string correlationId)
    {
        var previous = CurrentId.Value;
        CurrentId.Value = correlationId;
        return new Scope(previous);
    }

    private sealed class Scope(string? previous) : IDisposable
    {
        public void Dispose() => CurrentId.Value = previous;
    }
}

public static class CorrelationHttpExtensions
{
    public static string GetCorrelationId(this HttpContext context)
    {
        if (context.Items.TryGetValue(CorrelationConstants.HttpContextItemKey, out var value)
            && value is string existing
            && !string.IsNullOrWhiteSpace(existing))
        {
            return existing;
        }

        return CorrelationContext.GetOrCreate();
    }
}

/// <summary>
/// Reads or generates <c>X-Correlation-Id</c>, echoes it on the response, tags the active
/// <see cref="Activity"/>, and attaches it to the logging scope.
/// </summary>
public sealed class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public async Task InvokeAsync(HttpContext context)
    {
        var incoming = context.Request.Headers[CorrelationConstants.HeaderName].FirstOrDefault();
        var correlationId = string.IsNullOrWhiteSpace(incoming)
            ? Guid.NewGuid().ToString("N")
            : incoming.Trim();

        context.Items[CorrelationConstants.HttpContextItemKey] = correlationId;
        context.Response.OnStarting(() =>
        {
            context.Response.Headers[CorrelationConstants.HeaderName] = correlationId;
            return Task.CompletedTask;
        });

        Activity.Current?.SetTag("ordergrid.correlation_id", correlationId);

        using (CorrelationContext.Push(correlationId))
        using (logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = correlationId }))
        {
            await next(context);
        }
    }
}

/// <summary>
/// Outgoing <see cref="HttpClient"/> handler that propagates the active correlation ID downstream.
/// </summary>
public sealed class CorrelationIdDelegatingHandler : DelegatingHandler
{
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (!request.Headers.Contains(CorrelationConstants.HeaderName))
        {
            var correlationId = CorrelationContext.GetOrCreate();
            request.Headers.TryAddWithoutValidation(CorrelationConstants.HeaderName, correlationId);
        }

        return base.SendAsync(request, cancellationToken);
    }
}
