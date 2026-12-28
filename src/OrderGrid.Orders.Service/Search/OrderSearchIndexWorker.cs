using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using OrderGrid.BuildingBlocks;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service.Search;

/// <summary>
/// Non-blocking micro-batch background indexer draining order updates from a bounded
/// <see cref="Channel{T}"/> configured with <see cref="BoundedChannelFullMode.DropWrite"/>.
/// Producers (<c>POST /api/v1/orders</c> and saga handlers) never block on search indexing.
/// </summary>
public sealed class OrderSearchIndexWorker : BackgroundService, IOrderSearchIndexer
{
    private readonly IOrderSearchIndex _searchIndex;
    private readonly OrderSearchOptions _options;
    private readonly ILogger<OrderSearchIndexWorker> _logger;
    private readonly Channel<OrderSearchDocument> _channel;

    private long _enqueuedCount;
    private long _indexedCount;
    private long _failedBatchCount;
    private long _droppedCount;
    private int _pendingApprox;
    private bool _indexEnsured;

    public OrderSearchIndexWorker(
        IOrderSearchIndex searchIndex,
        OrderSearchOptions options,
        ILogger<OrderSearchIndexWorker> logger)
    {
        _searchIndex = searchIndex;
        _options = options;
        _logger = logger;

        _channel = Channel.CreateBounded<OrderSearchDocument>(
            new BoundedChannelOptions(_options.EffectiveChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                SingleWriter = false
            });
    }

    public bool TryEnqueue(OrderSearchDocument document)
    {
        ArgumentNullException.ThrowIfNull(document);

        if (_channel.Writer.TryWrite(document))
        {
            Interlocked.Increment(ref _enqueuedCount);
            Interlocked.Increment(ref _pendingApprox);
            return true;
        }

        Interlocked.Increment(ref _droppedCount);
        OrderGridDiagnostics.SearchDocumentsDropped.Add(1);
        _logger.LogWarning("Search index queue full; dropped update for order {OrderId} (v{Version}).",
            document.Id, document.Version);
        return false;
    }

    public OrderSearchIndexStats GetStats() => new(
        Interlocked.Read(ref _enqueuedCount),
        Interlocked.Read(ref _indexedCount),
        Interlocked.Read(ref _failedBatchCount),
        Interlocked.Read(ref _droppedCount),
        Math.Max(0, Volatile.Read(ref _pendingApprox)));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batchSize = _options.EffectiveBatchSize;
        var flushInterval = _options.EffectiveFlushInterval;
        var batch = new Dictionary<Guid, OrderSearchDocument>(batchSize);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!await _channel.Reader.WaitToReadAsync(stoppingToken))
                {
                    break;
                }

                // Collect up to batchSize documents or until flushInterval expires.
                var deadline = DateTimeOffset.UtcNow.Add(flushInterval);
                while (batch.Count < batchSize)
                {
                    while (batch.Count < batchSize && _channel.Reader.TryRead(out var doc))
                    {
                        Interlocked.Decrement(ref _pendingApprox);
                        CoalesceDocument(batch, doc);
                    }

                    if (batch.Count >= batchSize)
                    {
                        break;
                    }

                    var remaining = deadline - DateTimeOffset.UtcNow;
                    if (remaining <= TimeSpan.Zero)
                    {
                        break;
                    }

                    using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken);
                    delayCts.CancelAfter(remaining);
                    try
                    {
                        if (!await _channel.Reader.WaitToReadAsync(delayCts.Token))
                        {
                            break;
                        }
                    }
                    catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
                    {
                        // Flush interval elapsed — flush whatever is collected.
                        break;
                    }
                }

                if (batch.Count > 0)
                {
                    await FlushBatchAsync([.. batch.Values], stoppingToken);
                    batch.Clear();
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Graceful shutdown — drain remaining queued items below.
        }
        finally
        {
            while (_channel.Reader.TryRead(out var doc))
            {
                Interlocked.Decrement(ref _pendingApprox);
                CoalesceDocument(batch, doc);
            }

            if (batch.Count > 0)
            {
                await FlushBatchAsync([.. batch.Values], CancellationToken.None);
            }
        }
    }

    private static void CoalesceDocument(Dictionary<Guid, OrderSearchDocument> batch, OrderSearchDocument doc)
    {
        if (!batch.TryGetValue(doc.Id, out var existing) || doc.Version >= existing.Version)
        {
            batch[doc.Id] = doc;
        }
    }

    private async Task FlushBatchAsync(IReadOnlyList<OrderSearchDocument> docs, CancellationToken cancellationToken)
    {
        if (!_indexEnsured)
        {
            var ensured = await _searchIndex.EnsureIndexAsync(cancellationToken);
            if (ensured.IsSuccess)
            {
                _indexEnsured = true;
            }
            else
            {
                Interlocked.Increment(ref _failedBatchCount);
                _logger.LogWarning("Failed to ensure search index '{Provider}': [{Code}] {Message}",
                    _searchIndex.ProviderName, ensured.Error.Code, ensured.Error.Message);
                return;
            }
        }

        var result = await _searchIndex.IndexBatchAsync(docs, cancellationToken);
        if (result.TryGetError(out var fault))
        {
            Interlocked.Increment(ref _failedBatchCount);
            _logger.LogWarning("Search micro-batch ({Count} docs) failed on '{Provider}': [{Code}] {Message}",
                docs.Count, _searchIndex.ProviderName, fault.Code, fault.Message);
            return;
        }

        var indexed = result.GetValue();
        Interlocked.Add(ref _indexedCount, indexed);
        OrderGridDiagnostics.SearchDocumentsIndexed.Add(indexed);
        OrderGridDiagnostics.SearchBatchesFlushed.Add(1);
    }
}
