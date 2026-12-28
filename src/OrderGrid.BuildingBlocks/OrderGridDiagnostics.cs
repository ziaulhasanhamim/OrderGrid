using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace OrderGrid.BuildingBlocks;

/// <summary>
/// Built-in OpenTelemetry-compatible <see cref="ActivitySource"/> and <see cref="Meter"/>
/// instrumentation for OrderGrid. Zero external telemetry collector required.
/// </summary>
public static class OrderGridDiagnostics
{
    public const string ServiceMeterName = "OrderGrid";
    public static readonly ActivitySource ActivitySource = new(ServiceMeterName, "1.0.0");
    public static readonly Meter Meter = new(ServiceMeterName, "1.0.0");

    public static readonly Counter<long> OrdersPlaced =
        Meter.CreateCounter<long>("ordergrid.orders.placed", "orders", "Total orders accepted.");

    public static readonly Counter<long> OrdersConfirmed =
        Meter.CreateCounter<long>("ordergrid.orders.confirmed", "orders", "Total orders confirmed.");

    public static readonly Counter<long> OrdersCancelled =
        Meter.CreateCounter<long>("ordergrid.orders.cancelled", "orders", "Total orders cancelled.");

    public static readonly Counter<long> InventoryReserved =
        Meter.CreateCounter<long>("ordergrid.inventory.reserved", "reservations", "Stock reservations created.");

    public static readonly Counter<long> InventoryRejected =
        Meter.CreateCounter<long>("ordergrid.inventory.rejected", "reservations", "Stock reservations rejected.");

    public static readonly Counter<long> InventoryExpired =
        Meter.CreateCounter<long>("ordergrid.inventory.expired", "reservations", "Stale stock reservations released by TTL sweeper.");

    public static readonly Counter<long> PaymentsAuthorized =
        Meter.CreateCounter<long>("ordergrid.payments.authorized", "payments", "Payments authorized.");

    public static readonly Counter<long> PaymentsFailed =
        Meter.CreateCounter<long>("ordergrid.payments.failed", "payments", "Payments declined or failed.");

    public static readonly Counter<long> PaymentsRefunded =
        Meter.CreateCounter<long>("ordergrid.payments.refunded", "payments", "Payments refunded.");

    public static readonly Counter<long> OutboxPublished =
        Meter.CreateCounter<long>("ordergrid.outbox.published", "messages", "Outbox messages published to event bus.");

    public static readonly Counter<long> OutboxRetries =
        Meter.CreateCounter<long>("ordergrid.outbox.retries", "messages", "Outbox publish retries.");

    public static readonly Counter<long> DeadLetteredEvents =
        Meter.CreateCounter<long>("ordergrid.dlq.enqueued", "messages", "Messages routed to dead-letter queue.");

    public static readonly Counter<long> DeadLetterReplayed =
        Meter.CreateCounter<long>("ordergrid.dlq.replayed", "messages", "Messages replayed from dead-letter queue.");

    public static readonly Histogram<double> EventHandlingDurationMs =
        Meter.CreateHistogram<double>("ordergrid.eventbus.handling_duration_ms", "ms", "Time taken to handle an integration event.");
}
