using BetterErrors;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service;

/// <summary>
/// Order aggregate enforcing explicit state-machine transitions and optimistic concurrency.
/// </summary>
public sealed class OrderAggregate
{
    private static readonly Dictionary<OrderStatus, OrderStatus[]> AllowedTransitions = new()
    {
        [OrderStatus.Pending] = [OrderStatus.AwaitingStock, OrderStatus.Cancelled, OrderStatus.Failed],
        [OrderStatus.AwaitingStock] = [OrderStatus.AwaitingPayment, OrderStatus.Cancelled, OrderStatus.Failed],
        [OrderStatus.AwaitingPayment] = [OrderStatus.Confirmed, OrderStatus.Cancelled, OrderStatus.Failed],
        [OrderStatus.Confirmed] = [],
        [OrderStatus.Cancelled] = [],
        [OrderStatus.Failed] = []
    };

    public Guid Id { get; init; }
    public required string CustomerId { get; init; }
    public required IReadOnlyList<OrderItemDto> Items { get; init; }
    public decimal TotalAmount { get; init; }
    public required string Currency { get; init; }
    public required string CorrelationId { get; init; }
    public string? PaymentFaultMode { get; init; }
    public OrderStatus Status { get; private set; } = OrderStatus.Pending;
    public int Version { get; private set; } = 1;
    public Guid? ReservationId { get; private set; }
    public Guid? PaymentId { get; private set; }
    public string? FailureReason { get; private set; }
    public string? FailureCode { get; private set; }
    public DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset UpdatedAt { get; private set; }

    public static Result<OrderAggregate> Create(CreateOrderRequest request, string correlationId, TimeProvider timeProvider)
    {
        var fieldErrors = new List<FieldError>();

        if (string.IsNullOrWhiteSpace(request.CustomerId))
        {
            fieldErrors.Add(new FieldError("customerId", "Customer ID is required.", ErrorCodes.Orders.ValidationFailed));
        }

        if (string.IsNullOrWhiteSpace(request.Currency) || request.Currency.Trim().Length != 3)
        {
            fieldErrors.Add(new FieldError("currency", "Currency must be a 3-letter ISO code.", ErrorCodes.Orders.ValidationFailed));
        }

        if (request.Items is null || request.Items.Count == 0)
        {
            fieldErrors.Add(new FieldError("items", "An order must contain at least one item.", ErrorCodes.Orders.EmptyItems));
        }
        else
        {
            for (var i = 0; i < request.Items.Count; i++)
            {
                var item = request.Items[i];
                if (string.IsNullOrWhiteSpace(item.Sku))
                {
                    fieldErrors.Add(new FieldError($"items[{i}].sku", "SKU is required.", ErrorCodes.Orders.ValidationFailed));
                }

                if (item.Quantity <= 0)
                {
                    fieldErrors.Add(new FieldError($"items[{i}].quantity", "Quantity must be greater than zero.", ErrorCodes.Orders.InvalidQuantity));
                }

                if (item.UnitPrice <= 0)
                {
                    fieldErrors.Add(new FieldError($"items[{i}].unitPrice", "Unit price must be greater than zero.", ErrorCodes.Orders.InvalidPrice));
                }
            }
        }

        if (fieldErrors.Count > 0)
        {
            return new ValidationError(
                $"Order validation failed with {fieldErrors.Count} error(s).",
                [.. fieldErrors],
                ErrorCodes.Orders.ValidationFailed)
                .WithHelp("Fix the listed order fields and resubmit.");
        }

        var now = timeProvider.GetUtcNow();
        var items = request.Items!
            .Select(i => new OrderItemDto(
                i.Sku.Trim().ToUpperInvariant(),
                i.Quantity,
                i.UnitPrice,
                string.IsNullOrWhiteSpace(i.Name) ? null : i.Name.Trim()))
            .ToArray();

        var aggregate = new OrderAggregate
        {
            Id = Guid.NewGuid(),
            CustomerId = request.CustomerId.Trim(),
            Items = items,
            TotalAmount = items.Sum(i => i.Quantity * i.UnitPrice),
            Currency = request.Currency.Trim().ToUpperInvariant(),
            CorrelationId = correlationId,
            PaymentFaultMode = request.PaymentFaultMode,
            Status = OrderStatus.AwaitingStock,
            Version = 1,
            CreatedAt = now,
            UpdatedAt = now
        };

        return aggregate;
    }

    public Result MarkStockReserved(Guid reservationId, DateTimeOffset now)
    {
        if (Status == OrderStatus.AwaitingPayment && ReservationId == reservationId)
        {
            return Result.Success; // idempotent replay
        }

        var check = EnsureTransition(OrderStatus.AwaitingPayment);
        if (check.IsFailure)
        {
            return check;
        }

        ReservationId = reservationId;
        ApplyTransition(OrderStatus.AwaitingPayment, now);
        return Result.Success;
    }

    public Result MarkConfirmed(Guid paymentId, DateTimeOffset now)
    {
        if (Status == OrderStatus.Confirmed && PaymentId == paymentId)
        {
            return Result.Success; // idempotent replay
        }

        var check = EnsureTransition(OrderStatus.Confirmed);
        if (check.IsFailure)
        {
            return check;
        }

        PaymentId = paymentId;
        ApplyTransition(OrderStatus.Confirmed, now);
        return Result.Success;
    }

    public Result Cancel(string reason, string? errorCode, int? expectedVersion, DateTimeOffset now)
    {
        if (expectedVersion.HasValue && expectedVersion.Value != Version)
        {
            return new ConflictError(
                $"Order '{Id}' version mismatch. Expected {expectedVersion.Value}, actual {Version}.",
                ErrorCodes.Orders.ConcurrencyConflict)
                .WithHelp("Refetch the latest order version and retry.");
        }

        if (Status == OrderStatus.Cancelled)
        {
            return new ConflictError(
                $"Order '{Id}' is already cancelled.",
                ErrorCodes.Orders.AlreadyCancelled);
        }

        var check = EnsureTransition(OrderStatus.Cancelled);
        if (check.IsFailure)
        {
            return check;
        }

        FailureReason = string.IsNullOrWhiteSpace(reason) ? "Order cancelled" : reason.Trim();
        FailureCode = errorCode;
        ApplyTransition(OrderStatus.Cancelled, now);
        return Result.Success;
    }

    public Result EnsureTransition(OrderStatus target)
    {
        if (AllowedTransitions.TryGetValue(Status, out var allowed) && allowed.Contains(target))
        {
            return Result.Success;
        }

        return new ConflictError(
            $"Cannot transition order '{Id}' from '{Status}' to '{target}'.",
            ErrorCodes.Orders.InvalidTransition)
            .WithHelp($"Order is currently in state '{Status}'.");
    }

    public OrderResponse ToResponse() => new(
        Id,
        CustomerId,
        Status,
        Items,
        TotalAmount,
        Currency,
        Version,
        ReservationId,
        PaymentId,
        FailureReason,
        FailureCode,
        CorrelationId,
        CreatedAt,
        UpdatedAt);

    private void ApplyTransition(OrderStatus target, DateTimeOffset now)
    {
        Status = target;
        Version++;
        UpdatedAt = now;
    }
}
