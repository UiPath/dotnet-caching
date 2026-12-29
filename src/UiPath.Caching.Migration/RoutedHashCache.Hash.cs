namespace UiPath.Caching.Migration;

// The IHashCache<T> surface of a routed hash cache: every abstract member is implemented here, explicitly, and has one rule in the test table HashMemberRules (Migration tests, Support/SurfaceRules).
// The span-key members and the sealed members of the interface forward to these, so they need no rule of their own.
internal sealed partial class RoutedHashCache<T>
{
    string IHashCache<T>.Name => _registration.Name;

    ValueTask<T?> IHashCache<T>.GetItemAsync(CacheKey cacheKey, string field, CancellationToken token) => ItemAsync(KeyOf(cacheKey), field, token);

    ValueTask<IDictionary<string, T?>> IHashCache<T>.GetAsync(CacheKey cacheKey, CancellationToken token) => FieldsAsync(KeyOf(cacheKey), null, token);

    ValueTask<IDictionary<string, T?>> IHashCache<T>.GetAsync(CacheKey cacheKey, string[] fields, CancellationToken token) => FieldsAsync(KeyOf(cacheKey), fields, token);

    ValueTask<ICacheEntry<IDictionary<string, T?>>> IHashCache<T>.GetCacheEntryAsync(CacheKey cacheKey, CancellationToken token) => EntryAsync(KeyOf(cacheKey), token);

    ValueTask<bool> IHashCache<T>.ContainsAsync(CacheKey cacheKey, CancellationToken token) => ContainsAsync(KeyOf(cacheKey), token);

    ValueTask<TimeSpan?> IHashCache<T>.TimeToLiveAsync(CacheKey cacheKey, CancellationToken token) => TimeToLiveAsync(KeyOf(cacheKey), token);

    ValueTask<DateTimeOffset?> IHashCache<T>.ExpireTimeAsync(CacheKey cacheKey, CancellationToken token) => ExpireTimeAsync(KeyOf(cacheKey), token);

    ValueTask<IDictionary<string, string?>?> IHashCache<T>.GetMetadataAsync(CacheKey cacheKey, CancellationToken token) => MetadataAsync(KeyOf(cacheKey), token);

    ValueTask<bool> IHashCache<T>.SetAsync(CacheKey cacheKey, IDictionary<string, T?> values, CancellationToken token) => StoredAsync(KeyOf(cacheKey), values, HashCacheSetOption.KeyReplace, default, null, token);

    ValueTask<bool> IHashCache<T>.SetAsync(CacheKey cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CancellationToken token) => StoredAsync(KeyOf(cacheKey), values, HashCacheSetOption.KeyReplace, Rel(expiration), null, token);

    ValueTask<bool> IHashCache<T>.SetAsync(CacheKey cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CancellationToken token) => StoredAsync(KeyOf(cacheKey), values, HashCacheSetOption.KeyReplace, Abs(expiration), null, token);

    ValueTask<bool> IHashCache<T>.SetAsync(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CancellationToken token) => StoredAsync(KeyOf(cacheKey), values, options.SetOption, ExpiryOf(options), options.Metadata, token);

    ValueTask<bool> IHashCache<T>.RefreshAsync(CacheKey cacheKey, CancellationToken token) => RefreshedAsync(KeyOf(cacheKey), default, false, null, token);

    ValueTask<bool> IHashCache<T>.RefreshAsync(CacheKey cacheKey, TimeSpan expiration, CancellationToken token) => RefreshedAsync(KeyOf(cacheKey), Rel(expiration), false, null, token);

    ValueTask<bool> IHashCache<T>.RefreshAsync(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token) => RefreshedAsync(KeyOf(cacheKey), Abs(expiration), false, null, token);

    ValueTask<bool> IHashCache<T>.RefreshAsync(CacheKey cacheKey, HashCacheEntryOptions options, CancellationToken token) => RefreshedAsync(KeyOf(cacheKey), ExpiryOf(options), true, options.Metadata, token);

    ValueTask<bool> IHashCache<T>.RemoveAsync(CacheKey cacheKey, CancellationToken token) => RemovedAsync(KeyOf(cacheKey), token);

    ValueTask<SnapshotRead<IDictionary<string, T?>>> ISpanKeyHashCache<T>.TryGetAsync(CacheKey cacheKey, CancellationToken token) => SnapshotAsync(KeyOf(cacheKey), token);

    ValueTask<bool> ISpanKeyHashCache<T>.RemoveFieldsAsync(CacheKey cacheKey, string[] fields, CancellationToken token) => FieldsRemovedAsync(KeyOf(cacheKey), fields, token);

    ValueTask<ConditionalWriteResult> ISpanKeyHashCache<T>.SetFieldsIfFieldEqualsAsync(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CancellationToken token) =>
        FieldsStoredIfAsync(KeyOf(cacheKey), guardField, guardValue, fields, ConditionalExpiryOf(options), token);

    ValueTask<ConditionalWriteResult> ISpanKeyHashCache<T>.RemoveIfFieldEqualsAsync(CacheKey cacheKey, string guardField, T? guardValue, CancellationToken token) =>
        RemovedIfAsync(KeyOf(cacheKey), guardField, guardValue, token);

    ValueTask<bool> IHashCache<T>.SetMetadataAsync(CacheKey cacheKey, IDictionary<string, string?> metadata, CancellationToken token) =>
        throw new NotSupportedException($"Hash cache '{_registration.Name}' cannot set metadata on its own: write it with the fields through SetAsync with options, or with a refresh.");

    // An explicit expiry only: none keeps the lifetime the hash has, so the registration's default does not apply, and a deadline that has elapsed is let through to delete the hash on a match.
    // The default value is that none; a deadline of MaxValue is an expiry taken off.
    private static CacheExpiry ConditionalExpiryOf(HashCacheEntryOptions options)
    {
        if (options.ExpireTime is { } at)
        {
            return CacheExpiry.At(at);
        }

        // The longest span is the no-expiry sentinel, the same as a deadline of MaxValue.
        if (options.TimeToLive == TimeSpan.MaxValue)
        {
            return CacheExpiry.At(DateTimeOffset.MaxValue);
        }

        return options.TimeToLive is { } life ? Rel(life) : default;
    }

    private static string KeyOf(CacheKey cacheKey) => cacheKey.IsNull ? throw new ArgumentException("A cache key is required.", nameof(cacheKey)) : cacheKey.Name;

    // What a conditional command answered about its condition, when it did: a result that is not a failure to send but an answer, which no other client is asked to overrule.
    private static WriteResult Noted(WriteResult result, System.Runtime.CompilerServices.StrongBox<ConditionalWriteResult?> answer)
    {
        if (result.ConditionNotMet)
        {
            answer.Value = ConditionalWriteResult.ConditionNotMet;
        }
        else if (result.ConditionUnavailable)
        {
            answer.Value = ConditionalWriteResult.Unavailable;
        }

        return result;
    }

    private static ConditionalWriteResult ConditionalResultOf(WriteOutcome outcome, ConditionalWriteResult? answer)
    {
        if (outcome == WriteOutcome.Committed)
        {
            return ConditionalWriteResult.Applied;
        }

        return answer ?? (outcome == WriteOutcome.Unknown ? ConditionalWriteResult.Unknown : ConditionalWriteResult.Unavailable);
    }

    // Cancelled while no command may still land (none was handed to a client, or every client that had it did not send it) nothing was sent; otherwise it may have run.
    private static ConditionalWriteResult CancelledResult(bool started) => started ? ConditionalWriteResult.Unknown : ConditionalWriteResult.Unavailable;

    private static IDictionary<string, T?> WholeHash(HashRead<T> read) => read.Kind == ReadOutcome.Found && read.Fields is { } found ? found : Empty();

    private static ICacheEntry<IDictionary<string, T?>> EntryOf(HashRead<T> read)
    {
        if (read.Kind == ReadOutcome.Found && read.Fields is { } found)
        {
            return Entries.Create(found, read.Expiration ?? DateTimeOffset.MaxValue, read.Metadata);
        }

        // A hash cached empty is there, with nothing in it.
        return read.Stops
            ? Entries.Create<IDictionary<string, T?>>(Empty(), read.Expiration ?? DateTimeOffset.MaxValue, read.Metadata)
            : Entries.Create<IDictionary<string, T?>>(Empty(), DateTimeOffset.MinValue);
    }

    // Every field asked for is answered, a missing one as null, whether the hash is there or not; a read that failed answers none.
    private static Dictionary<string, T?> Selected(HashRead<T> read, string[] fields)
    {
        if (read.Kind is not (ReadOutcome.Found or ReadOutcome.Absent))
        {
            return Empty();
        }

        var selected = new Dictionary<string, T?>(fields.Length, StringComparer.Ordinal);
        foreach (var field in fields)
        {
            selected[field] = read.Fields is { } held && held.TryGetValue(field, out var value) ? value : null;
        }

        return selected;
    }

    private static Dictionary<string, T?> Empty() => [with(StringComparer.Ordinal)];

    private static CacheExpiry Rel(TimeSpan expiration) => CacheExpiry.After(CacheExpiration.ThrowIfNotPositive(expiration));

    private static ValueTask<WriteResult> DeleteOnAsync(IHashPathClient<T> client, string key, string[]? fields, StandardDeleteSet? standards, CancellationToken token)
    {
        if (fields is not null)
        {
            return client.RemoveFieldsAsync(key, fields, token);
        }

        return standards is not null && client is KeyMoveHashClient<T> managed
            ? managed.RemoveSharedAsync(key, standards, token)
            : client.RemoveAsync(key, token);
    }

    private CacheExpiry Abs(DateTimeOffset expiration) => CacheExpiry.At(CacheExpiration.ThrowIfNotFuture(expiration, _core.Clock.GetUtcNow()));

    private CacheExpiry ExpiryOf(HashCacheEntryOptions options)
    {
        if (options.ExpireTime is { } at)
        {
            return Abs(at);
        }

        return options.TimeToLive is { } life ? Rel(life) : default;
    }

    // No expiry given: the registration's default, as a single write applies it.
    private CacheExpiry Resolve(CacheExpiry expiry)
    {
        if (expiry.Relative is not null || expiry.Deadline is not null)
        {
            return expiry;
        }

        return _registration.DefaultExpiry is { } life ? CacheExpiry.After(life) : CacheExpiry.At(DateTimeOffset.MaxValue);
    }

    private async ValueTask<Loaded> ReadSurfaceAsync(string key, string[]? fields, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            return await ReadAsync(key, fields, route, token).ConfigureAwait(false);
        }
        catch (CacheUnavailableException)
        {
            return WithoutAnswer(route);
        }
    }

    private async ValueTask<T?> ItemAsync(string key, string field, CancellationToken token)
    {
        HashFields.ValidateFieldForRead(field);
        var read = (await ReadSurfaceAsync(key, [field], token).ConfigureAwait(false)).Read;
        return read.Fields is { } fields && fields.TryGetValue(field, out var value) ? value : null;
    }

    private async ValueTask<IDictionary<string, T?>> FieldsAsync(string key, string[]? fields, CancellationToken token)
    {
        // An empty selector reads the whole hash, as the standard cache does.
        if (fields is { Length: 0 })
        {
            fields = null;
        }

        if (fields is not null)
        {
            HashFields.ValidateFieldsForRead(fields);
        }

        var read = (await ReadSurfaceAsync(key, fields, token).ConfigureAwait(false)).Read;
        return fields is null ? WholeHash(read) : Selected(read, fields);
    }

    private async ValueTask<ICacheEntry<IDictionary<string, T?>>> EntryAsync(string key, CancellationToken token) =>
        EntryOf((await ReadSurfaceAsync(key, null, token).ConfigureAwait(false)).Read);

    private async ValueTask<SnapshotRead<IDictionary<string, T?>>> SnapshotAsync(string key, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var loaded = await ReadSurfaceAsync(key, null, token).ConfigureAwait(false);
        return loaded.Unread switch
        {
            ReadOutcome.Unavailable => new(SnapshotOutcome.Failed, null),
            ReadOutcome.Unreadable => new(SnapshotOutcome.Unreadable, null),
            _ => EntryOf(loaded.Read) is { Found: true } entry ? new(SnapshotOutcome.Found, entry) : new(SnapshotOutcome.Absent, null),
        };
    }

    private async ValueTask<IDictionary<string, string?>?> MetadataAsync(string key, CancellationToken token)
    {
        var read = (await ReadSurfaceAsync(key, null, token).ConfigureAwait(false)).Read;
        return read.Kind == ReadOutcome.Found ? read.Metadata : null;
    }

    // The client says whether the key is there when it can, as the library does for a hash cached empty; otherwise a read answers.
    private async ValueTask<bool> ContainsAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            if (!route.Hold && await Client(route).ContainsAsync(key, token).ConfigureAwait(false) is { } present)
            {
                return present;
            }

            var read = (await ReadAsync(key, null, route, token).ConfigureAwait(false)).Read;
            return read.Kind == ReadOutcome.Found || read.Stops;
        }
        catch (Exception ex) when (Unserved(ex, route, token))
        {
            return false;
        }
    }

    private async ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            return await Client(route).ExpireTimeAsync(key, token).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unserved(ex, route, token))
        {
            return null;
        }
    }

    private async ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken token)
    {
        if (await ExpireTimeAsync(key, token).ConfigureAwait(false) is not { } expires)
        {
            return null;
        }

        var left = expires - _core.Clock.GetUtcNow();
        return left < TimeSpan.Zero ? TimeSpan.Zero : left;
    }

    private async ValueTask<bool> StoredAsync(string key, IDictionary<string, T?> values, HashCacheSetOption mode, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken token)
    {
        HashFields.ValidateForWrite(values);
        using var admission = Admit(out var route);
        token.ThrowIfCancellationRequested();
        var options = new HashWriteOptions(mode, Deadline(expiry), metadata);
        if (mode == HashCacheSetOption.HashReplace && values.Count == 0 && metadata is null)
        {
            return IsLive(options.Deadline);
        }

        // The source cannot keep metadata, so a write that carries it never goes there from the library.
        var path = metadata is null ? route : route with { NoFallback = true };
        try
        {
            var outcome = await MutateAsync(key, path, (client, ct) => StoreOnClientAsync(client, key, path, values, options, ct), null, token).ConfigureAwait(false);
            return outcome == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    // The deadline is judged when the command runs, after the key's lock: a replace whose deadline passed meanwhile is a delete, and a delete reaches every live version.
    private ValueTask<WriteResult> StoreOnClientAsync(IHashPathClient<T> client, string key, Route route, IDictionary<string, T?> values, HashWriteOptions options, CancellationToken token)
    {
        if (IsLive(options.Deadline))
        {
            return client.SetAsync(key, values, options, token);
        }

        return options.Mode == HashCacheSetOption.KeyReplace ? UnionOf(route, key)(client, token) : ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent);
    }

    private bool IsLive(DateTimeOffset? deadline) => deadline is not { } at || at > _core.Clock.GetUtcNow();

    private async ValueTask<bool> RefreshedAsync(string key, CacheExpiry expiry, bool withMetadata, IDictionary<string, string?>? metadata, CancellationToken token)
    {
        using var admission = Admit(out var route);
        var resolved = Resolve(expiry);
        Command command = withMetadata ? (client, ct) => client.RefreshAsync(key, resolved, metadata, ct) : (client, ct) => client.RefreshAsync(key, resolved, ct);
        try
        {
            return await MutateAsync(key, route with { NoFallback = true }, command, null, token).ConfigureAwait(false) == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    private async ValueTask<bool> RemovedAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        try
        {
            return await MutateAsync(key, route, UnionOf(route, key), null, token).ConfigureAwait(false) == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }

    // A versioned hash cache runs a delete of the whole hash or of fields for every other live version after its own; a bypass stays on the older client alone.
    // A hash cache has no local tier (its LocalCap must be zero) and no topic, so no other version has anything to evict.
    private Command UnionOf(Route route, string key, string[]? fields = null)
    {
        // Cutover can still send a bypassed call to the library, so choose its versions when the command runs.
        if (_versions is not { } versions || versions.Others.Length == 0 || (route.Bypass && _cutover is null))
        {
            return (client, token) => DeleteOnAsync(client, key, fields, null, token);
        }

        return async (client, token) =>
        {
            var source = ReferenceEquals(client, _source);
            var sourceOnly = source && LibraryStampPending;
            var standards = fields is null && versions.SharesStandardKeys && client is KeyMoveHashClient<T>
                ? new StandardDeleteSet()
                : null;
            var result = await DeleteOnAsync(client, key, fields, standards, token).ConfigureAwait(false);

            // The route was asked again right before the command: a bypass sends it to the older client, and cutover that applied meanwhile sends it to the library.
            string[] others = route.Bypass && source ? [] : versions.Others;

            // A failed delete of another version is sent again as a delete of the whole hash, which drops no less than the fields asked for.
            return await UnionDelete.RunAsync(result, others, _versionClients, c => DeleteOnAsync(c, key, fields, standards, token), v => VersionDeleteFailed(v, key, route), token, sourceDelete: sourceOnly ? v => _core.DeleteSourceVersionAsync(_cutover, _versionedKeys, v, key, fields, token) : null).ConfigureAwait(false);
        };
    }

    private void VersionDeleteFailed(string version, string key, Route route) =>
        VersionDeleteRetries.Failed(_core, _versionDeletes, _registration.Name, _registration.Group, version, key, route);

    private ValueTask<bool> RetryVersionDeleteAsync(string version, string key) =>
        LibraryStampPending
            ? VersionDeleteRetries.RetrySourceAsync(_core, _cutover, _versions!, _versionedKeys, version, key)
            : VersionDeleteRetries.SendAgainAsync(_versionClients, _versions!, version, key, static (client, k, token) => client.RemoveAsync(k, token), _core.StopToken);

    private ValueTask<bool> SweepVersionAsync(string version) =>
        LibraryStampPending
            ? ValueTask.FromResult(false)
            : VersionDeleteRetries.SweepAsync(_versionedKeys, _sweep, version, _registration.Name, _core.StopToken);

    // The conditional writes take the route, the write fence and the key lock of a Set or a Remove, so a move treats them the same. The condition is evaluated by the client
    // that holds the hash for the route (the library, or the source in the source path), and an answer about the condition (it did not hold, or the move state does not support it) is not
    // a failure to send: it does not fall back to the other client and writes nothing. Other versions of a versioned cache are not touched: the condition is about the hash of this version alone.
    private async ValueTask<ConditionalWriteResult> FieldsStoredIfAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, CacheExpiry expiry, CancellationToken token)
    {
        HashFields.ValidateFieldForRead(guardField);
        HashFields.ValidateForWrite(fields);
        using var admission = Admit(out var route);

        // A relative life is not turned into a deadline here: it goes to the client as a span, and the client counts it when it sends, after the write fence, the key's lock, the encoding of the fields and the wait for the connection,
    // so none of them uses it up. A deadline that was given stays one, and every client sends it as it is.
        HashWriteOptions? options = null;
        var answer = new System.Runtime.CompilerServices.StrongBox<ConditionalWriteResult?>();
        var started = new System.Runtime.CompilerServices.StrongBox<bool>();
        try
        {
            var outcome = await MutateAsync(
                key,
                route,
                async (client, ct) =>
                {
                    started.Value = true;

                    var sent = options ??= ConditionalOptionsOf(expiry);
                    var result = await StoreOnClientIfAsync(client, key, guardField, guardValue, fields, sent, ct).ConfigureAwait(false);

                    // A client that did not send leaves nothing that may still land.
                    started.Value = result.Outcome != WriteOutcome.NotSent;
                    return Noted(result, answer);
                },
                null,
                token,
                () => answer.Value is not null).ConfigureAwait(false);
            return ConditionalResultOf(outcome, answer.Value);
        }
        catch (CacheUnavailableException)
        {
            return ConditionalWriteResult.Unavailable;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return CancelledResult(started.Value);
        }
    }

    // Omitted and infinite are different: the deadline is null for both, and Persist says the caller asked for none. A finite relative life stays a span.
    private HashWriteOptions ConditionalOptionsOf(CacheExpiry expiry)
    {
        var deadline = ExpiryDeadline.Of(expiry, _core.Clock, null);
        return deadline is not null && expiry.Relative is { } span
            ? new HashWriteOptions(HashCacheSetOption.HashReplace, null, null) { Relative = span }
            : new HashWriteOptions(HashCacheSetOption.HashReplace, deadline, null) { Persist = expiry.Deadline == DateTimeOffset.MaxValue };
    }

    private async ValueTask<ConditionalWriteResult> RemovedIfAsync(string key, string guardField, T? guardValue, CancellationToken token)
    {
        HashFields.ValidateFieldForRead(guardField);
        using var admission = Admit(out var route);
        var answer = new System.Runtime.CompilerServices.StrongBox<ConditionalWriteResult?>();
        var started = new System.Runtime.CompilerServices.StrongBox<bool>();
        try
        {
            var outcome = await MutateAsync(
                key,
                route,
                async (client, ct) =>
                {
                    started.Value = true;
                    var result = await client.RemoveIfAsync(key, guardField, guardValue, ct).ConfigureAwait(false);
                    started.Value = result.Outcome != WriteOutcome.NotSent;
                    return Noted(result, answer);
                },
                null,
                token,
                () => answer.Value is not null).ConfigureAwait(false);
            return ConditionalResultOf(outcome, answer.Value);
        }
        catch (CacheUnavailableException)
        {
            return ConditionalWriteResult.Unavailable;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return CancelledResult(started.Value);
        }
    }

    // The deadline is judged when the command runs, after the key's lock: a merge whose deadline passed meanwhile removes the hash when the condition holds.
    private ValueTask<WriteResult> StoreOnClientIfAsync(IHashPathClient<T> client, string key, string guardField, T? guardValue, IDictionary<string, T?> fields, HashWriteOptions options, CancellationToken token) =>
        IsLive(options.Deadline)
            ? client.SetFieldsIfAsync(key, guardField, guardValue, fields, options, token)
            : client.RemoveIfAsync(key, guardField, guardValue, token);
    private async ValueTask<bool> FieldsRemovedAsync(string key, string[] fields, CancellationToken token)
    {
        HashFields.ValidateFieldsForWrite(fields);
        using var admission = Admit(out var route);
        try
        {
            return await MutateAsync(key, route, UnionOf(route, key, fields), null, token).ConfigureAwait(false) == WriteOutcome.Committed;
        }
        catch (CacheUnavailableException)
        {
            return false;
        }
    }
}
