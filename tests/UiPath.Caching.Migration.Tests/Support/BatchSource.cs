using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A plain source with a batch read over <paramref name="inner"/>, which records what each kind of read was asked for.</summary>
internal sealed class BatchSource(ISourceCache<Item> inner) : ISourceCache<Item>
{
    private readonly ConcurrentQueue<string> _singleReads = [];

    /// <summary>The keys of each batch read, in order.</summary>
    public ConcurrentQueue<string[]> Batches { get; } = [];

    public IReadOnlyCollection<string> SingleReads => _singleReads;

    /// <summary>What a key answers whatever is stored, in both kinds of read.</summary>
    public Dictionary<string, SourceRead<Item>> Answers { get; } = [with(StringComparer.Ordinal)];

    /// <summary>Runs after the batch has read its values and before it answers.</summary>
    public Func<CancellationToken, Task>? BeforeReply { get; set; }

    /// <summary>Replaces the reply of the batch.</summary>
    public Func<SourceRead<Item>[], SourceRead<Item>[]?>? Reply { get; set; }

    public ValueTask<SourceRead<Item>> GetAsync(string key, CancellationToken cancellationToken)
    {
        _singleReads.Enqueue(key);
        return ReadAsync(key, cancellationToken);
    }

    public async ValueTask<SourceRead<Item>[]?> ReadManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken)
    {
        Batches.Enqueue([.. keys]);
        var reads = new SourceRead<Item>[keys.Count];
        for (var i = 0; i < reads.Length; i++)
        {
            reads[i] = await ReadAsync(keys[i], cancellationToken);
        }

        if (BeforeReply is { } before)
        {
            await before(cancellationToken);
        }

        return Reply is { } reply ? reply(reads) : reads;
    }

    public ValueTask<WriteResult> SetAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => inner.SetAsync(key, value, expiry, cancellationToken);

    public ValueTask<AddResult> TryAddAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => inner.TryAddAsync(key, value, expiry, cancellationToken);

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => inner.RemoveAsync(key, cancellationToken);

    public ValueTask ClearAsync(CancellationToken cancellationToken) => inner.ClearAsync(cancellationToken);

    private ValueTask<SourceRead<Item>> ReadAsync(string key, CancellationToken cancellationToken) =>
        Answers.TryGetValue(key, out var answer) ? ValueTask.FromResult(answer) : inner.GetAsync(key, cancellationToken);
}
