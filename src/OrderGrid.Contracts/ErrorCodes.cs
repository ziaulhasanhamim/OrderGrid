using BetterErrors;

namespace OrderGrid.Contracts;

/// <summary>
/// Canonical dot-delimited error codes shared across all OrderGrid services.
/// </summary>
public static class ErrorCodes
{
    public static class Orders
    {
        public static readonly ErrorCode ValidationFailed = ErrorCode.From("Orders.ValidationFailed");
        public static readonly ErrorCode EmptyItems = ErrorCode.From("Orders.EmptyItems");
        public static readonly ErrorCode InvalidQuantity = ErrorCode.From("Orders.InvalidQuantity");
        public static readonly ErrorCode InvalidPrice = ErrorCode.From("Orders.InvalidPrice");
        public static readonly ErrorCode NotFound = ErrorCode.From("Orders.NotFound");
        public static readonly ErrorCode InvalidTransition = ErrorCode.From("Orders.InvalidTransition");
        public static readonly ErrorCode ConcurrencyConflict = ErrorCode.From("Orders.ConcurrencyConflict");
        public static readonly ErrorCode AlreadyCancelled = ErrorCode.From("Orders.AlreadyCancelled");
        public static readonly ErrorCode DuplicateIdempotencyKey = ErrorCode.From("Orders.DuplicateIdempotencyKey");
        public static readonly ErrorCode IdempotencyInProgress = ErrorCode.From("Orders.IdempotencyInProgress");
    }

    public static class Inventory
    {
        public static readonly ErrorCode SkuNotFound = ErrorCode.From("Inventory.SkuNotFound");
        public static readonly ErrorCode InsufficientStock = ErrorCode.From("Inventory.InsufficientStock");
        public static readonly ErrorCode InvalidStockLevel = ErrorCode.From("Inventory.InvalidStockLevel");
        public static readonly ErrorCode ReservationNotFound = ErrorCode.From("Inventory.ReservationNotFound");
        public static readonly ErrorCode ReservationExpired = ErrorCode.From("Inventory.ReservationExpired");
        public static readonly ErrorCode ConcurrencyConflict = ErrorCode.From("Inventory.ConcurrencyConflict");
    }

    public static class Payments
    {
        public static readonly ErrorCode NotFound = ErrorCode.From("Payments.NotFound");
        public static readonly ErrorCode Declined = ErrorCode.From("Payments.Declined");
        public static readonly ErrorCode TransientFailure = ErrorCode.From("Payments.TransientFailure");
        public static readonly ErrorCode Timeout = ErrorCode.From("Payments.Timeout");
        public static readonly ErrorCode InvalidAmount = ErrorCode.From("Payments.InvalidAmount");
        public static readonly ErrorCode AlreadyRefunded = ErrorCode.From("Payments.AlreadyRefunded");
        public static readonly ErrorCode CircuitOpen = ErrorCode.From("Payments.CircuitOpen");
        public static readonly ErrorCode DuplicateIdempotencyKey = ErrorCode.From("Payments.DuplicateIdempotencyKey");
    }

    public static class Notifications
    {
        public static readonly ErrorCode DeliveryFailed = ErrorCode.From("Notifications.DeliveryFailed");
        public static readonly ErrorCode DeadLetterNotFound = ErrorCode.From("Notifications.DeadLetterNotFound");
    }

    public static class Gateway
    {
        public static readonly ErrorCode DownstreamUnavailable = ErrorCode.From("Gateway.DownstreamUnavailable");
        public static readonly ErrorCode DownstreamTimeout = ErrorCode.From("Gateway.DownstreamTimeout");
        public static readonly ErrorCode RateLimited = ErrorCode.From("Gateway.RateLimited");
        public static readonly ErrorCode BadRoute = ErrorCode.From("Gateway.BadRoute");
    }

    public static class Messaging
    {
        public static readonly ErrorCode QueueFull = ErrorCode.From("Messaging.QueueFull");
        public static readonly ErrorCode SerializationFailed = ErrorCode.From("Messaging.SerializationFailed");
        public static readonly ErrorCode DeadLetterNotFound = ErrorCode.From("Messaging.DeadLetterNotFound");
        public static readonly ErrorCode PoisonMessage = ErrorCode.From("Messaging.PoisonMessage");
    }

    public static class Search
    {
        public static readonly ErrorCode InvalidQuery = ErrorCode.From("Search.InvalidQuery");
        public static readonly ErrorCode Unavailable = ErrorCode.From("Search.Unavailable");
        public static readonly ErrorCode Timeout = ErrorCode.From("Search.Timeout");
        public static readonly ErrorCode DependencyFailed = ErrorCode.From("Search.DependencyFailed");
        public static readonly ErrorCode IndexFailed = ErrorCode.From("Search.IndexFailed");
        public static readonly ErrorCode QueueFull = ErrorCode.From("Search.QueueFull");
    }

    public static class Streaming
    {
        public static readonly ErrorCode Saturated = ErrorCode.From("Streaming.Saturated");
    }
}
