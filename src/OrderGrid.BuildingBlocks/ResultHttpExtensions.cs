using BetterErrors;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;

namespace OrderGrid.BuildingBlocks;

/// <summary>
/// Maps BetterErrors <see cref="Result"/>, <see cref="Result{T}"/>, and <see cref="Fault"/>
/// values to RFC 9457 <see cref="ProblemDetails"/> HTTP responses.
/// </summary>
public static class ResultHttpExtensions
{
    public static IResult ToHttpResult(this Result result, HttpContext? httpContext = null)
        => result switch
        {
            Unit => Results.NoContent(),
            Fault fault => fault.ToProblemResult(httpContext),
            _ => Results.Problem(
                title: "Uninitialized Result",
                detail: "The operation returned an uninitialized Result value.",
                statusCode: StatusCodes.Status500InternalServerError)
        };

    public static IResult ToHttpResult<T>(
        this Result<T> result,
        HttpContext? httpContext = null,
        Func<T, IResult>? onSuccess = null)
        => result switch
        {
            T value => onSuccess is not null ? onSuccess(value) : Results.Ok(value),
            Fault fault => fault.ToProblemResult(httpContext),
            _ => Results.Problem(
                title: "Uninitialized Result",
                detail: "The operation returned an uninitialized Result value.",
                statusCode: StatusCodes.Status500InternalServerError)
        };

    public static IResult ToCreatedHttpResult<T>(
        this Result<T> result,
        Func<T, string> locationFactory,
        HttpContext? httpContext = null)
        => result.ToHttpResult(httpContext, value => Results.Created(locationFactory(value), value));

    public static IResult ToProblemResult(this Fault fault, HttpContext? httpContext = null)
    {
        var problem = fault.ToProblemDetails(httpContext);
        return Results.Problem(problem);
    }

    public static ProblemDetails ToProblemDetails(this Fault fault, HttpContext? httpContext = null)
    {
        var statusCode = fault.ToHttpStatusCode();
        var code = fault.Code.IsEmpty ? fault.Category.ToString() : fault.Code.Value;

        var problem = new ProblemDetails
        {
            Status = statusCode,
            Title = ResolveTitle(fault),
            Detail = fault.Message,
            Type = $"https://ordergrid.dev/errors/{Uri.EscapeDataString(code)}",
            Instance = httpContext?.Request.Path.Value
        };

        problem.Extensions["code"] = code;
        problem.Extensions["category"] = fault.Category.ToString();
        problem.Extensions["retryable"] = fault.IsRetryable;

        if (!string.IsNullOrWhiteSpace(fault.Help))
        {
            problem.Extensions["help"] = fault.Help;
        }

        var correlationId = httpContext?.GetCorrelationId() ?? CorrelationContext.Current;
        if (!string.IsNullOrWhiteSpace(correlationId))
        {
            problem.Extensions["correlationId"] = correlationId;
        }

        switch (fault)
        {
            case ValidationError validation:
                problem.Extensions["errors"] = validation.Errors
                    .GroupBy(e => e.Field, StringComparer.OrdinalIgnoreCase)
                    .ToDictionary(
                        g => g.Key,
                        g => g.Select(e => new
                        {
                            message = e.Message,
                            code = e.Code?.Value
                        }).ToArray(),
                        StringComparer.OrdinalIgnoreCase);
                break;

            case AggregateError aggregate:
                var flattened = aggregate.Flatten();
                problem.Extensions["errors"] = flattened.Errors
                    .Select(inner => new
                    {
                        code = inner.Code.IsEmpty ? inner.Category.ToString() : inner.Code.Value,
                        category = inner.Category.ToString(),
                        message = inner.Message,
                        retryable = inner.IsRetryable,
                        help = inner.Help
                    }).ToArray();
                break;
        }

        if (fault.Cause is not null)
        {
            problem.Extensions["cause"] = new
            {
                code = fault.Cause.Code.IsEmpty ? fault.Cause.Category.ToString() : fault.Cause.Code.Value,
                category = fault.Cause.Category.ToString(),
                message = fault.Cause.Message
            };
        }

        if (fault.Metadata is { Count: > 0 } metadata)
        {
            problem.Extensions["metadata"] = metadata;
        }

        return problem;
    }

    private static string ResolveTitle(Fault fault) => fault switch
    {
        ValidationError => "Validation Failed",
        NotFoundError => "Resource Not Found",
        ConflictError => "Resource Conflict",
        UnauthorizedError => "Unauthorized",
        ForbiddenError => "Forbidden",
        TimeoutError => "Request Timeout",
        PreconditionError => "Precondition Failed",
        UnprocessableError => "Unprocessable Entity",
        RateLimitError => "Too Many Requests",
        CancelledError => "Request Cancelled",
        DependencyError => "Downstream Dependency Failure",
        UnavailableError => "Service Unavailable",
        AggregateError => "Multiple Errors Occurred",
        UnexpectedError => "Internal Server Error",
        _ => "Request Error"
    };
}
