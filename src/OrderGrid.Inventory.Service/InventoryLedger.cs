using BetterErrors;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Inventory.Service;

public sealed record ReservationOptions(
    TimeSpan HoldTtl = default,
    TimeSpan SweepInterval = default)
{
    public TimeSpan EffectiveHoldTtl => HoldTtl == default ? TimeSpan.FromMinutes(5) : HoldTtl;
    public TimeSpan EffectiveSweepInterval => SweepInterval == default ? TimeSpan.FromSeconds(5) : SweepInterval;
}

public sealed record ReservationRecord(
    Guid ReservationId,
    Guid OrderId,
    string CorrelationId,
    IReadOnlyList<OrderItemDto> Items,
    DateTimeOffset CreatedAt,
    DateTimeOffset ExpiresAt,
    bool Committed,
    bool Released);

/// <summary>
/// Thread-safe inventory stock ledger using <see cref="Lock"/> to prevent overselling
/// under high concurrency, with atomic multi-SKU holds and TTL expiry support.
/// </summary>
public sealed class InventoryLedger
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, StockEntry> _catalog = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<Guid, ReservationEntry> _reservations = [];
    private readonly TimeProvider _timeProvider;
    private readonly ReservationOptions _options;

    public InventoryLedger(TimeProvider? timeProvider = null, ReservationOptions? options = null, bool seedDefaults = true)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _options = options ?? new ReservationOptions();

        if (seedDefaults)
        {
            var now = _timeProvider.GetUtcNow();
            Seed("SKU-LAPTOP-PRO", "Pro Workstation Laptop 16", 25, now);
            Seed("SKU-KEYBOARD-MX", "Mechanical Keyboard MX", 60, now);
            Seed("SKU-MONITOR-4K", "UltraSharp 4K Monitor 32", 18, now);
            Seed("SKU-DOCK-TB4", "Thunderbolt 4 Pro Dock", 40, now);
            Seed("SKU-HEADSET-ANC", "Noise-Cancelling Headset", 35, now);
        }
    }

    private void Seed(string sku, string name, int available, DateTimeOffset now)
    {
        _catalog[sku] = new StockEntry
        {
            Sku = sku,
            Name = name,
            Available = available,
            Reserved = 0,
            Version = 1,
            UpdatedAt = now
        };
    }

    public IReadOnlyList<InventoryItemResponse> ListAll()
    {
        lock (_gate)
        {
            return _catalog.Values
                .OrderBy(x => x.Sku, StringComparer.OrdinalIgnoreCase)
                .Select(x => x.ToResponse())
                .ToList();
        }
    }

    public Result<InventoryItemResponse> GetSku(string sku)
    {
        if (string.IsNullOrWhiteSpace(sku))
        {
            return Fault.Validation("sku", "SKU is required.").WithCode(ErrorCodes.Inventory.SkuNotFound);
        }

        lock (_gate)
        {
            return _catalog.TryGetValue(sku.Trim(), out var entry)
                ? entry.ToResponse()
                : Fault.NotFoundFor("Sku", sku.Trim().ToUpperInvariant()).WithCode(ErrorCodes.Inventory.SkuNotFound);
        }
    }

    public Result<InventoryItemResponse> UpdateStock(string sku, UpdateStockRequest request)
    {
        if (string.IsNullOrWhiteSpace(sku))
        {
            return Fault.Validation("sku", "SKU is required.").WithCode(ErrorCodes.Inventory.SkuNotFound);
        }

        if (request.AvailableQuantity < 0)
        {
            return Fault.Validation("availableQuantity", "Available quantity cannot be negative.")
                .WithCode(ErrorCodes.Inventory.InvalidStockLevel);
        }

        var normalized = sku.Trim().ToUpperInvariant();
        var now = _timeProvider.GetUtcNow();

        lock (_gate)
        {
            if (_catalog.TryGetValue(normalized, out var existing))
            {
                if (request.ExpectedVersion.HasValue && request.ExpectedVersion.Value != existing.Version)
                {
                    return new ConflictError(
                        $"SKU '{normalized}' version mismatch. Expected {request.ExpectedVersion.Value}, actual {existing.Version}.",
                        ErrorCodes.Inventory.ConcurrencyConflict);
                }

                existing.Available = request.AvailableQuantity;
                if (!string.IsNullOrWhiteSpace(request.Name))
                {
                    existing.Name = request.Name.Trim();
                }

                existing.Version++;
                existing.UpdatedAt = now;
                return existing.ToResponse();
            }

            var created = new StockEntry
            {
                Sku = normalized,
                Name = string.IsNullOrWhiteSpace(request.Name) ? normalized : request.Name.Trim(),
                Available = request.AvailableQuantity,
                Reserved = 0,
                Version = 1,
                UpdatedAt = now
            };
            _catalog[normalized] = created;
            return created.ToResponse();
        }
    }

    public Result<ReservationRecord> TryReserve(
        Guid orderId,
        string correlationId,
        IReadOnlyList<OrderItemDto> items,
        TimeSpan? ttlOverride = null)
    {
        if (items.Count == 0)
        {
            return Fault.Validation("items", "At least one item is required for reservation.")
                .WithCode(ErrorCodes.Orders.EmptyItems);
        }

        var now = _timeProvider.GetUtcNow();
        var ttl = ttlOverride ?? _options.EffectiveHoldTtl;

        lock (_gate)
        {
            if (_reservations.TryGetValue(orderId, out var existing) && !existing.Released)
            {
                return existing.ToRecord(); // idempotent duplicate event
            }

            // Consolidate duplicate SKUs within the same order before validating stock.
            var aggregated = items
                .GroupBy(i => i.Sku.Trim().ToUpperInvariant(), StringComparer.OrdinalIgnoreCase)
                .Select(g => (Sku: g.Key, Quantity: g.Sum(x => x.Quantity)))
                .ToList();

            var shortages = new List<Fault>();
            foreach (var (sku, quantity) in aggregated)
            {
                if (quantity <= 0)
                {
                    shortages.Add(Fault.Validation(sku, $"Quantity for SKU '{sku}' must be positive.")
                        .WithCode(ErrorCodes.Orders.InvalidQuantity));
                    continue;
                }

                if (!_catalog.TryGetValue(sku, out var entry))
                {
                    shortages.Add(Fault.NotFoundFor("Sku", sku).WithCode(ErrorCodes.Inventory.SkuNotFound));
                    continue;
                }

                if (entry.Available < quantity)
                {
                    shortages.Add(new ConflictError(
                        $"Insufficient stock for SKU '{sku}'. Requested {quantity}, available {entry.Available}.",
                        ErrorCodes.Inventory.InsufficientStock));
                }
            }

            if (shortages.Count == 1)
            {
                OrderGridDiagnostics.InventoryRejected.Add(1);
                return shortages[0];
            }

            if (shortages.Count > 1)
            {
                OrderGridDiagnostics.InventoryRejected.Add(1);
                return new AggregateError(shortages, ErrorCodes.Inventory.InsufficientStock);
            }

            // All checks passed — commit atomic reservation across all SKUs.
            foreach (var (sku, quantity) in aggregated)
            {
                var entry = _catalog[sku];
                entry.Available -= quantity;
                entry.Reserved += quantity;
                entry.Version++;
                entry.UpdatedAt = now;
            }

            var reservation = new ReservationEntry
            {
                ReservationId = Guid.NewGuid(),
                OrderId = orderId,
                CorrelationId = correlationId,
                Items = items.Select(i => new OrderItemDto(i.Sku.Trim().ToUpperInvariant(), i.Quantity, i.UnitPrice)).ToArray(),
                CreatedAt = now,
                ExpiresAt = now.Add(ttl)
            };

            _reservations[orderId] = reservation;
            OrderGridDiagnostics.InventoryReserved.Add(1);
            return reservation.ToRecord();
        }
    }

    public Result CommitReservation(Guid orderId)
    {
        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (!_reservations.TryGetValue(orderId, out var reservation))
            {
                return Fault.NotFoundFor("Reservation", orderId).WithCode(ErrorCodes.Inventory.ReservationNotFound);
            }

            if (reservation.Committed)
            {
                return Result.Success;
            }

            if (reservation.Released)
            {
                return new ConflictError(
                    $"Reservation for order '{orderId}' has already been released.",
                    ErrorCodes.Inventory.ReservationExpired);
            }

            foreach (var item in reservation.Items)
            {
                if (_catalog.TryGetValue(item.Sku, out var entry))
                {
                    entry.Reserved = Math.Max(0, entry.Reserved - item.Quantity);
                    entry.Version++;
                    entry.UpdatedAt = now;
                }
            }

            reservation.Committed = true;
            return Result.Success;
        }
    }

    public Result<int> ReleaseReservation(Guid orderId, string reason)
    {
        var now = _timeProvider.GetUtcNow();
        lock (_gate)
        {
            if (!_reservations.TryGetValue(orderId, out var reservation))
            {
                return 0; // idempotent release when no hold exists
            }

            if (reservation.Released || reservation.Committed)
            {
                return 0;
            }

            var unitsReleased = 0;
            foreach (var item in reservation.Items)
            {
                if (_catalog.TryGetValue(item.Sku, out var entry))
                {
                    entry.Reserved = Math.Max(0, entry.Reserved - item.Quantity);
                    entry.Available += item.Quantity;
                    entry.Version++;
                    entry.UpdatedAt = now;
                    unitsReleased += item.Quantity;
                }
            }

            reservation.Released = true;
            return unitsReleased;
        }
    }

    public IReadOnlyList<(Guid OrderId, string CorrelationId, int UnitsReleased)> SweepExpiredReservations()
    {
        var now = _timeProvider.GetUtcNow();
        var expired = new List<(Guid, string, int)>();

        lock (_gate)
        {
            foreach (var reservation in _reservations.Values)
            {
                if (reservation.Committed || reservation.Released || reservation.ExpiresAt > now)
                {
                    continue;
                }

                var unitsReleased = 0;
                foreach (var item in reservation.Items)
                {
                    if (_catalog.TryGetValue(item.Sku, out var entry))
                    {
                        entry.Reserved = Math.Max(0, entry.Reserved - item.Quantity);
                        entry.Available += item.Quantity;
                        entry.Version++;
                        entry.UpdatedAt = now;
                        unitsReleased += item.Quantity;
                    }
                }

                reservation.Released = true;
                expired.Add((reservation.OrderId, reservation.CorrelationId, unitsReleased));
                OrderGridDiagnostics.InventoryExpired.Add(1);
            }
        }

        return expired;
    }

    public Result<ReservationRecord> GetReservation(Guid orderId)
    {
        lock (_gate)
        {
            return _reservations.TryGetValue(orderId, out var entry)
                ? entry.ToRecord()
                : Fault.NotFoundFor("Reservation", orderId).WithCode(ErrorCodes.Inventory.ReservationNotFound);
        }
    }

    private sealed class StockEntry
    {
        public required string Sku { get; init; }
        public required string Name { get; set; }
        public int Available { get; set; }
        public int Reserved { get; set; }
        public int Version { get; set; }
        public DateTimeOffset UpdatedAt { get; set; }

        public InventoryItemResponse ToResponse() => new(Sku, Name, Available, Reserved, Version, UpdatedAt);
    }

    private sealed class ReservationEntry
    {
        public required Guid ReservationId { get; init; }
        public required Guid OrderId { get; init; }
        public required string CorrelationId { get; init; }
        public required IReadOnlyList<OrderItemDto> Items { get; init; }
        public required DateTimeOffset CreatedAt { get; init; }
        public required DateTimeOffset ExpiresAt { get; init; }
        public bool Committed { get; set; }
        public bool Released { get; set; }

        public ReservationRecord ToRecord() => new(
            ReservationId, OrderId, CorrelationId, Items, CreatedAt, ExpiresAt, Committed, Released);
    }
}
