using System.Diagnostics;
using BetterErrors;
using OrderGrid.Contracts;

namespace OrderGrid.Orders.Service.Search;

/// <summary>
/// Thread-safe, zero-dependency tokenized inverted index with Damerau-Levenshtein
/// fuzzy matching (handles missing letters, insertions, substitutions, and adjacent
/// transpositions such as <c>"chiken"</c> / <c>"chciken"</c> -&gt; <c>"chicken"</c>),
/// prefix matching, field-weighted relevance scoring, highlight snippets, filtering,
/// sorting, and pagination.
/// </summary>
public sealed class InMemoryOrderSearchIndex : IOrderSearchIndex
{
    private static readonly char[] TokenSeparators =
    [
        ' ', '\t', '\r', '\n', '@', '.', ',', ';', ':', '-', '_', '/', '\\', '(', ')', '[', ']', '{', '}', '"', '\''
    ];

    private readonly Lock _gate = new();
    private readonly Dictionary<Guid, IndexedEntry> _documents = [];
    private readonly Dictionary<string, HashSet<Guid>> _invertedIndex = new(StringComparer.Ordinal);

    public string ProviderName => "InMemory";

    public Task<Result> EnsureIndexAsync(CancellationToken cancellationToken = default)
        => Task.FromResult(Result.Success);

    public Task<Result<int>> IndexBatchAsync(
        IReadOnlyList<OrderSearchDocument> documents,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(documents);
        lock (_gate)
        {
            foreach (var doc in documents)
            {
                UpsertUnsafe(doc);
            }
        }

        return Task.FromResult<Result<int>>(documents.Count);
    }

    public Task<Result<OrderSearchResult>> SearchAsync(
        OrderSearchQuery query,
        CancellationToken cancellationToken = default)
    {
        var validated = OrderSearchValidation.Validate(query);
        if (validated.TryGetError(out var validationFault))
        {
            return Task.FromResult<Result<OrderSearchResult>>(validationFault);
        }

        var sw = Stopwatch.StartNew();
        var queryTokens = Tokenize(query.Query);
        var hasQuery = queryTokens.Length > 0;

        List<OrderSearchHit> matches = [];

        lock (_gate)
        {
            IEnumerable<IndexedEntry> candidates = _documents.Values;

            foreach (var entry in candidates)
            {
                var doc = entry.Document;

                if (query.Status.HasValue && doc.Status != query.Status.Value)
                {
                    continue;
                }

                if (!string.IsNullOrWhiteSpace(query.CustomerId)
                    && !string.Equals(doc.CustomerId, query.CustomerId.Trim(), StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (query.MinTotal.HasValue && doc.TotalAmount < query.MinTotal.Value)
                {
                    continue;
                }

                if (query.MaxTotal.HasValue && doc.TotalAmount > query.MaxTotal.Value)
                {
                    continue;
                }

                if (query.FromDate.HasValue && doc.UpdatedAt < query.FromDate.Value)
                {
                    continue;
                }

                if (query.ToDate.HasValue && doc.UpdatedAt > query.ToDate.Value)
                {
                    continue;
                }

                if (!hasQuery)
                {
                    matches.Add(new OrderSearchHit(doc, 1.0));
                    continue;
                }

                var (score, highlights) = ScoreDocument(entry, queryTokens);
                if (score > 0.0)
                {
                    matches.Add(new OrderSearchHit(doc, Math.Round(score, 4), highlights.Count > 0 ? highlights : null));
                }
            }
        }

        var sortField = OrderSearchValidation.ResolveSortField(query);
        var ordered = ApplySorting(matches, sortField, query.SortDescending);
        var total = ordered.Count;
        var pageItems = ordered
            .Skip((query.Page - 1) * query.PageSize)
            .Take(query.PageSize)
            .ToArray();

        sw.Stop();
        var hasNext = ((long)query.Page * query.PageSize) < total;

        return Task.FromResult<Result<OrderSearchResult>>(new OrderSearchResult(
            pageItems,
            total,
            query.Page,
            query.PageSize,
            hasNext,
            sw.ElapsedMilliseconds,
            ProviderName));
    }

    public Task<Result> DeleteAsync(Guid orderId, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            RemoveUnsafe(orderId);
        }

        return Task.FromResult(Result.Success);
    }

    private void UpsertUnsafe(OrderSearchDocument doc)
    {
        RemoveUnsafe(doc.Id);

        var fields = new Dictionary<string, (double Weight, string[] Tokens, string RawValue)>(StringComparer.Ordinal)
        {
            ["orderNumber"] = (3.0, Tokenize(doc.OrderNumber), doc.OrderNumber),
            ["itemNames"] = (2.0, Tokenize(string.Join(' ', doc.ItemNames)), string.Join(", ", doc.ItemNames)),
            ["customerId"] = (2.0, Tokenize(doc.CustomerId), doc.CustomerId),
            ["skus"] = (1.5, Tokenize(string.Join(' ', doc.Skus)), string.Join(", ", doc.Skus)),
            ["failureReason"] = (1.0, Tokenize(doc.FailureReason), doc.FailureReason ?? string.Empty),
            ["correlationId"] = (1.0, Tokenize(doc.CorrelationId), doc.CorrelationId)
        };

        var allTokens = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, (_, tokens, _)) in fields)
        {
            foreach (var token in tokens)
            {
                allTokens.Add(token);
            }
        }

        foreach (var token in allTokens)
        {
            if (!_invertedIndex.TryGetValue(token, out var set))
            {
                set = [];
                _invertedIndex[token] = set;
            }

            set.Add(doc.Id);
        }

        _documents[doc.Id] = new IndexedEntry(doc, fields, allTokens);
    }

    private void RemoveUnsafe(Guid orderId)
    {
        if (!_documents.Remove(orderId, out var existing))
        {
            return;
        }

        foreach (var token in existing.AllTokens)
        {
            if (_invertedIndex.TryGetValue(token, out var set))
            {
                set.Remove(orderId);
                if (set.Count == 0)
                {
                    _invertedIndex.Remove(token);
                }
            }
        }
    }

    private static (double Score, Dictionary<string, IReadOnlyList<string>> Highlights) ScoreDocument(
        IndexedEntry entry,
        string[] queryTokens)
    {
        var totalScore = 0.0;
        var highlights = new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal);
        var matchedFieldTerms = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var qToken in queryTokens)
        {
            var maxAllowedDistance = GetAutoFuzziness(qToken.Length);

            foreach (var (fieldName, (weight, docTokens, _)) in entry.Fields)
            {
                var bestFieldTokenScore = 0.0;
                string? bestMatchedToken = null;

                foreach (var dToken in docTokens)
                {
                    var matchScore = ComputeTokenScore(qToken, dToken, maxAllowedDistance);
                    if (matchScore > bestFieldTokenScore)
                    {
                        bestFieldTokenScore = matchScore;
                        bestMatchedToken = dToken;
                    }
                }

                if (bestFieldTokenScore > 0.0 && bestMatchedToken is not null)
                {
                    totalScore += bestFieldTokenScore * weight;
                    if (!matchedFieldTerms.TryGetValue(fieldName, out var terms))
                    {
                        terms = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        matchedFieldTerms[fieldName] = terms;
                    }

                    terms.Add(bestMatchedToken);
                }
            }
        }

        foreach (var (fieldName, terms) in matchedFieldTerms)
        {
            var raw = entry.Fields[fieldName].RawValue;
            if (!string.IsNullOrEmpty(raw))
            {
                highlights[fieldName] = [HighlightText(raw, terms)];
            }
        }

        return (totalScore, highlights);
    }

    private static double ComputeTokenScore(string queryToken, string docToken, int maxDistance)
    {
        // Exact match — highest relevance
        if (string.Equals(queryToken, docToken, StringComparison.Ordinal))
        {
            return 1.0;
        }

        // Prefix match — great for partial typing like "wireles" -> "wireless"
        if (docToken.StartsWith(queryToken, StringComparison.Ordinal))
        {
            var ratio = (double)queryToken.Length / docToken.Length;
            return 0.75 + (0.2 * ratio);
        }

        if (maxDistance <= 0)
        {
            return 0.0;
        }

        // Quick length-bound rejection before edit distance calculation
        if (Math.Abs(queryToken.Length - docToken.Length) > maxDistance)
        {
            return 0.0;
        }

        var distance = DamerauLevenshteinDistance(queryToken, docToken);
        if (distance > maxDistance)
        {
            return 0.0;
        }

        var maxLen = Math.Max(queryToken.Length, docToken.Length);
        var similarity = 1.0 - ((double)distance / maxLen);
        return similarity * 0.65;
    }

    /// <summary>
    /// Adaptive fuzziness matching Elasticsearch's <c>AUTO</c> behavior:
    /// 1–2 chars: exact/prefix only; 3–5 chars: edit distance &lt;= 1; 6+ chars: edit distance &lt;= 2.
    /// </summary>
    public static int GetAutoFuzziness(int length) => length switch
    {
        <= 2 => 0,
        <= 5 => 1,
        _ => 2
    };

    /// <summary>
    /// Computes optimal string alignment Damerau-Levenshtein distance, treating
    /// insertion, deletion, substitution, and adjacent transposition each as cost 1.
    /// </summary>
    public static int DamerauLevenshteinDistance(ReadOnlySpan<char> source, ReadOnlySpan<char> target)
    {
        var n = source.Length;
        var m = target.Length;
        if (n == 0) return m;
        if (m == 0) return n;

        var prevPrev = new int[m + 1];
        var prev = new int[m + 1];
        var curr = new int[m + 1];

        for (var j = 0; j <= m; j++)
        {
            prev[j] = j;
        }

        for (var i = 1; i <= n; i++)
        {
            curr[0] = i;
            for (var j = 1; j <= m; j++)
            {
                var cost = source[i - 1] == target[j - 1] ? 0 : 1;
                var min = Math.Min(
                    Math.Min(prev[j] + 1, curr[j - 1] + 1),
                    prev[j - 1] + cost);

                if (i > 1 && j > 1 && source[i - 1] == target[j - 2] && source[i - 2] == target[j - 1])
                {
                    min = Math.Min(min, prevPrev[j - 2] + 1);
                }

                curr[j] = min;
            }

            (prevPrev, prev, curr) = (prev, curr, prevPrev);
        }

        return prev[m];
    }

    private static string HighlightText(string raw, HashSet<string> matchedTerms)
    {
        var result = raw;
        foreach (var term in matchedTerms.OrderByDescending(t => t.Length))
        {
            var idx = result.IndexOf(term, StringComparison.OrdinalIgnoreCase);
            if (idx >= 0)
            {
                result = string.Concat(
                    result[..idx],
                    "<mark>",
                    result.Substring(idx, term.Length),
                    "</mark>",
                    result[(idx + term.Length)..]);
            }
        }

        return result;
    }

    private static List<OrderSearchHit> ApplySorting(List<OrderSearchHit> hits, string sortField, bool descending)
    {
        IOrderedEnumerable<OrderSearchHit> ordered = sortField switch
        {
            "_score" => descending
                ? hits.OrderByDescending(h => h.Score).ThenByDescending(h => h.Document.UpdatedAt)
                : hits.OrderBy(h => h.Score).ThenByDescending(h => h.Document.UpdatedAt),
            "createdAt" => descending
                ? hits.OrderByDescending(h => h.Document.CreatedAt).ThenByDescending(h => h.Document.Id)
                : hits.OrderBy(h => h.Document.CreatedAt).ThenBy(h => h.Document.Id),
            "totalAmount" => descending
                ? hits.OrderByDescending(h => h.Document.TotalAmount).ThenByDescending(h => h.Document.UpdatedAt)
                : hits.OrderBy(h => h.Document.TotalAmount).ThenByDescending(h => h.Document.UpdatedAt),
            _ => descending
                ? hits.OrderByDescending(h => h.Document.UpdatedAt).ThenByDescending(h => h.Document.Id)
                : hits.OrderBy(h => h.Document.UpdatedAt).ThenBy(h => h.Document.Id)
        };

        return ordered.ToList();
    }

    private static string[] Tokenize(string? input)
    {
        if (string.IsNullOrWhiteSpace(input))
        {
            return [];
        }

        return input
            .ToLowerInvariant()
            .Split(TokenSeparators, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Distinct(StringComparer.Ordinal)
            .ToArray();
    }

    private sealed record IndexedEntry(
        OrderSearchDocument Document,
        Dictionary<string, (double Weight, string[] Tokens, string RawValue)> Fields,
        HashSet<string> AllTokens);
}
