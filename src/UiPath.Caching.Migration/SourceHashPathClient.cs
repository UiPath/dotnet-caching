namespace UiPath.Caching.Migration;

internal sealed class SourceHashPathClient<T>(ISourceHashCache<T> source, string cacheName, TimeProvider clock) : IHashPathClient<T>
    where T : class
{
    public TimeSpan? SettleWithin => null;

    public async ValueTask<HashRead<T>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var read = await GetAsync(key, fields, cancellationToken).ConfigureAwait(false);
        if (read.Kind != ReadOutcome.Found)
        {
            return HashRead<T>.Of(read.Kind);
        }

        if (read.Value is not { Count: > 0 } value)
        {
            return HashRead<T>.Of(ReadOutcome.Absent);
        }

        var found = new HashRead<T>(ReadOutcome.Found, value, null);
        return fields is null ? found : found.Only(fields);
    }

    public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken) => ValueTask.FromResult<bool?>(null);

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"The source of hash cache '{cacheName}' reports no expiry.");

    public async ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        if (options.Metadata is not null)
        {
            throw new NotSupportedException($"The source of hash cache '{cacheName}' cannot store metadata, so a write that carries it is refused.");
        }

        try
        {
            return await source.SetAsync(key, fields, options.Mode, CacheExpiry.At(options.Deadline ?? DateTimeOffset.MaxValue), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            return await source.RemoveAsync(key, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        if (options.Metadata is not null)
        {
            throw new NotSupportedException($"The source of hash cache '{cacheName}' cannot store metadata, so a write that carries it is refused.");
        }

        try
        {
            return await source.SetFieldsIfFieldEqualsAsync(key, guardField, guardValue, fields, ConditionalExpiry(options, clock), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, T? guardValue, CancellationToken cancellationToken)
    {
        try
        {
            return await source.RemoveIfFieldEqualsAsync(key, guardField, guardValue, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public async ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        try
        {
            return await source.RemoveFieldsAsync(key, fields, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return WriteOutcome.Unknown;
        }
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"The source of hash cache '{cacheName}' has no refresh.");

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken) =>
        throw new NotSupportedException($"The source of hash cache '{cacheName}' has no refresh.");

    /// <summary>A create, so a hash written while the generator ran stays; an unreadable or empty one is replaced, or the generator would run on every call.</summary>
    public async ValueTask<WriteResult> FillAsync(string key, IDictionary<string, T?> fields, HashWriteOptions options, HashFillBox<T>? stored, CancellationToken cancellationToken)
    {
        var replace = options with { Mode = HashCacheSetOption.KeyReplace };

        // A fill that carries metadata is refused as a write of it is.
        if (options.Metadata is not null)
        {
            return await SetAsync(key, fields, replace, cancellationToken).ConfigureAwait(false);
        }

        var created = await TryAddAsync(key, fields, options.Deadline, cancellationToken).ConfigureAwait(false);
        if (created.Outcome != AddOutcome.Exists)
        {
            return created.Outcome switch
            {
                AddOutcome.Added => WriteOutcome.Committed,
                AddOutcome.NotSent => WriteOutcome.NotSent,
                _ => new WriteResult(WriteOutcome.Unknown, created.SettleWithin),
            };
        }

        // The raw answer: a row that holds nothing reads as a miss, so it is replaced as an unreadable one is.
        var winner = await ReadWinnerAsync(key, cancellationToken).ConfigureAwait(false);
        if (winner.Kind == ReadOutcome.Unreadable || winner is { Kind: ReadOutcome.Found, Value: not { Count: > 0 } })
        {
            return await SetAsync(key, fields, replace, cancellationToken).ConfigureAwait(false);
        }

        if (stored is not null)
        {
            stored.Lost = true;
            stored.Stored = winner.Value;
        }

        return WriteOutcome.NotSent;
    }

    // A source reads the deadline of an expiry, as ISourceHashCache documents, so a life that counts from the send becomes a deadline here, as late as the call allows: right before the source is asked.
    // No expiry for one asked for, and the default expiry for one not named, which the source reads as keeping the lifetime the hash has.
    private static CacheExpiry ConditionalExpiry(HashWriteOptions options, TimeProvider clock)
    {
        if (options.Persist)
        {
            return CacheExpiry.At(DateTimeOffset.MaxValue);
        }

        if (options.Relative is { } life)
        {
            return ExpiryDeadline.Of(CacheExpiry.After(life), clock, null) is { } at ? CacheExpiry.At(at) : default;
        }

        return options.Deadline is { } deadline ? CacheExpiry.At(deadline) : default;
    }

    private async ValueTask<AddResult> TryAddAsync(string key, IDictionary<string, T?> fields, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        try
        {
            return await source.TryAddAsync(key, fields, CacheExpiry.At(deadline ?? DateTimeOffset.MaxValue), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return AddOutcome.Unknown;
        }
    }

    private async ValueTask<SourceRead<IDictionary<string, T?>>> GetAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        try
        {
            return await source.GetAsync(key, fields, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return SourceRead<IDictionary<string, T?>>.Unavailable;
        }
    }

    // Nothing was written after a create that found the key. A call cancelled by the end of this read has no winner and sends nothing more, and the router ends it as cancelled.
    private async ValueTask<SourceRead<IDictionary<string, T?>>> ReadWinnerAsync(string key, CancellationToken cancellationToken)
    {
        try
        {
            var winner = await GetAsync(key, null, cancellationToken).ConfigureAwait(false);
            return cancellationToken.IsCancellationRequested ? SourceRead<IDictionary<string, T?>>.Unavailable : winner;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return SourceRead<IDictionary<string, T?>>.Unavailable;
        }
    }
}
