using BetterErrors;
using Microsoft.Extensions.Logging.Abstractions;
using OrderGrid.Contracts;
using OrderGrid.Orders.Service.Search;
using Xunit;

namespace OrderGrid.Tests.Unit;

public sealed class InMemoryOrderSearchAndWorkerTests
{
    [Theory]
    [InlineData("chiken", "Organic Chicken Breast")]
    [InlineData("chciken", "Organic Chicken Breast")]
    [InlineData("lapotp", "Laptop Pro 16")]
    [InlineData("wireles", "Wireless Headset ANC")]
    public async Task FuzzySearch_MatchesMissingLettersTranspositionsAndPrefixes(string typoQuery, string expectedItem)
    {
        var index = new InMemoryOrderSearchIndex();
        var now = DateTimeOffset.UtcNow;

        Assert.True((await index.IndexBatchAsync([
            MakeDoc("Organic Chicken Breast", "SKU-CHICKEN-ORG", "chef@example.com", OrderStatus.Confirmed, 24.99m, now),
            MakeDoc("Laptop Pro 16", "SKU-LAPTOP-PRO", "dev@example.com", OrderStatus.Confirmed, 1999.00m, now),
            MakeDoc("Wireless Headset ANC", "SKU-HEADSET-ANC", "audio@example.com", OrderStatus.Confirmed, 249.00m, now),
            MakeDoc("Standing Desk Frame", "SKU-DESK-PRO", "office@example.com", OrderStatus.Confirmed, 499.00m, now)
        ])).IsSuccess);

        var result = await index.SearchAsync(new OrderSearchQuery(Query: typoQuery));

        Assert.True(result.IsSuccess);
        var hits = result.GetValue().Items;
        Assert.NotEmpty(hits);
        Assert.Contains(expectedItem, hits[0].Document.ItemNames);
        Assert.NotNull(hits[0].Highlights);
        Assert.Contains("<mark>", hits[0].Highlights!["itemNames"][0], StringComparison.Ordinal);
    }

    [Fact]
    public async Task Search_RanksExactMatchAbovePrefixAndFuzzyMatch()
    {
        var index = new InMemoryOrderSearchIndex();
        var now = DateTimeOffset.UtcNow;

        var exact = MakeDoc("Chicken Biryani", "SKU-CHICKEN-01", "a@example.com", OrderStatus.Confirmed, 18m, now);
        var fuzzy = MakeDoc("Chickerella Pasta", "SKU-PASTA-01", "b@example.com", OrderStatus.Confirmed, 15m, now);

        Assert.True((await index.IndexBatchAsync([fuzzy, exact])).IsSuccess);

        var result = await index.SearchAsync(new OrderSearchQuery(Query: "chicken"));

        Assert.True(result.IsSuccess);
        var hits = result.GetValue().Items;
        Assert.True(hits.Count >= 1);
        Assert.Equal(exact.Id, hits[0].Document.Id);
        if (hits.Count > 1)
        {
            Assert.True(hits[0].Score > hits[1].Score);
        }
    }

    [Fact]
    public async Task Search_SupportsStatusCustomerAmountDateFiltersAndPagination()
    {
        var index = new InMemoryOrderSearchIndex();
        var baseTime = new DateTimeOffset(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);

        Assert.True((await index.IndexBatchAsync([
            MakeDoc("Laptop Air", "SKU-LAP-1", "alice@example.com", OrderStatus.Confirmed, 999m, baseTime),
            MakeDoc("Laptop Pro", "SKU-LAP-2", "alice@example.com", OrderStatus.Confirmed, 1999m, baseTime.AddMinutes(10)),
            MakeDoc("Laptop Mini", "SKU-LAP-3", "alice@example.com", OrderStatus.Cancelled, 799m, baseTime.AddMinutes(20)),
            MakeDoc("Laptop Max", "SKU-LAP-4", "bob@example.com", OrderStatus.Confirmed, 2499m, baseTime.AddMinutes(30))
        ])).IsSuccess);

        var filtered = await index.SearchAsync(new OrderSearchQuery(
            Query: "lapotp",
            Status: OrderStatus.Confirmed,
            CustomerId: "alice@example.com",
            MinTotal: 900m,
            MaxTotal: 2000m,
            FromDate: baseTime,
            ToDate: baseTime.AddMinutes(15),
            Page: 1,
            PageSize: 1));

        Assert.True(filtered.IsSuccess);
        var page1 = filtered.GetValue();
        Assert.Equal(2, page1.TotalCount);
        Assert.True(page1.HasNextPage);
        Assert.Single(page1.Items);

        // Invalid range returns ValidationError
        var invalid = await index.SearchAsync(new OrderSearchQuery(MinTotal: 500m, MaxTotal: 100m, Page: 0));
        Assert.True(invalid.IsFailure);
        Assert.IsType<ValidationError>(invalid.Error);
        Assert.Equal(ErrorCodes.Search.InvalidQuery, invalid.Error.Code);
    }

    [Fact]
    public async Task OrderSearchIndexWorker_IndexesMicroBatchesAndCoalescesDuplicateVersions()
    {
        var index = new InMemoryOrderSearchIndex();
        var options = new OrderSearchOptions
        {
            BatchSize = 10,
            FlushIntervalMs = 40,
            ChannelCapacity = 64
        };

        using var worker = new OrderSearchIndexWorker(index, options, NullLogger<OrderSearchIndexWorker>.Instance);
        await worker.StartAsync(CancellationToken.None);

        try
        {
            var id = Guid.NewGuid();
            var now = DateTimeOffset.UtcNow;
            var v1 = MakeDoc("Chicken Sandwich", "SKU-CHK", "dave@example.com", OrderStatus.AwaitingStock, 12m, now) with { Id = id, Version = 1 };
            var v2 = v1 with { Status = OrderStatus.Confirmed, Version = 2, UpdatedAt = now.AddSeconds(1) };

            Assert.True(worker.TryEnqueue(v1));
            Assert.True(worker.TryEnqueue(v2));

            // Poll until indexed
            OrderSearchResult? found = null;
            var deadline = DateTimeOffset.UtcNow.AddSeconds(3);
            while (DateTimeOffset.UtcNow < deadline)
            {
                var res = await index.SearchAsync(new OrderSearchQuery(Query: "chiken"));
                if (res.IsSuccess && res.GetValue().TotalCount == 1)
                {
                    found = res.GetValue();
                    break;
                }

                await Task.Delay(20);
            }

            Assert.NotNull(found);
            var hit = Assert.Single(found!.Items);
            Assert.Equal(OrderStatus.Confirmed, hit.Document.Status);
            Assert.Equal(2, hit.Document.Version);
            Assert.True(worker.GetStats().EnqueuedCount >= 2);
            Assert.True(worker.GetStats().IndexedCount >= 1);
        }
        finally
        {
            await worker.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void OrderSearchIndexWorker_WhenChannelFull_DropsNonBlockinglyAndTracksCount()
    {
        var index = new InMemoryOrderSearchIndex();
        var options = new OrderSearchOptions
        {
            BatchSize = 10,
            FlushIntervalMs = 100,
            ChannelCapacity = 2
        };

        // Do NOT start the worker so the channel fills immediately.
        using var worker = new OrderSearchIndexWorker(index, options, NullLogger<OrderSearchIndexWorker>.Instance);
        var now = DateTimeOffset.UtcNow;

        for (var i = 0; i < 10; i++)
        {
            worker.TryEnqueue(MakeDoc($"Item {i}", $"SKU-{i}", "u@example.com", OrderStatus.AwaitingStock, 10m, now));
        }

        var stats = worker.GetStats();
        Assert.Equal(10, stats.EnqueuedCount + stats.DroppedCount);
    }

    private static OrderSearchDocument MakeDoc(
        string itemName,
        string sku,
        string customerId,
        OrderStatus status,
        decimal total,
        DateTimeOffset updatedAt)
    {
        var id = Guid.NewGuid();
        return new OrderSearchDocument(
            id,
            OrderSearchDocument.FormatOrderNumber(id),
            customerId,
            status,
            [sku],
            [itemName],
            total,
            "USD",
            1,
            null,
            null,
            null,
            null,
            $"corr-{id:N}",
            updatedAt,
            updatedAt);
    }
}
