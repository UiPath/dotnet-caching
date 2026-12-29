namespace UiPath.Caching.Migration.Tests.Support;

internal sealed class StoredHash
{
    public Dictionary<string, Item?> Fields { get; set; } = [];

    public DateTimeOffset? Expiration { get; set; }

    public IDictionary<string, string?>? Metadata { get; set; }

    /// <summary>The hash is cached empty: a marker that is the answer, with no field in it.</summary>
    public bool CachedEmpty { get; set; }
}

/// <summary>One Redis, as both the source and the library path of a hash cache see it: a view over a shared store with scripted outcomes.</summary>
internal sealed class FakeHashBackend(Dictionary<string, StoredHash> store, ManualTimeProvider clock) : ISourceHashCache<Item>, IHashPathClient<Item>, IDisposable
{
    private readonly List<string> _log = [];

    public ReadOutcome? ReadOverride { get; set; }

    /// <summary>A miss is one that nobody read, as an instance move answers while its source is taken as down.</summary>
    public bool NotAsked { get; set; }

    public WriteOutcome WriteOutcome { get; set; } = WriteOutcome.Committed;

    /// <summary>With an unknown outcome, whether the command lands anyway, as a late commit does.</summary>
    public bool UnknownLands { get; set; }

    /// <summary>A conditional write is not sent, as a key move state that does not support it answers.</summary>
    public bool ConditionalUnavailable { get; set; }

    public TimeSpan? SettleWithin { get; set; }

    public bool? ContainsAnswer { get; set; }

    /// <summary>What the expiry read answers whatever is stored, when set; an expired hash is not found otherwise.</summary>
    public DateTimeOffset? ReportedExpiry { get; set; }

    /// <summary>The client runs key move forms: it has no other client to fall back on.</summary>
    public bool Moving { get; set; }

    public bool NoFallback => Moving;

    public bool Disposed { get; private set; }

    /// <summary>Thrown by every read and write, as an adapter whose server is down throws.</summary>
    public Exception? Failure { get; set; }

    /// <summary>What the key retry hold of a key answers; the shared no-retry sentinel when not set.</summary>
    public Func<string, Task>? Settled { get; set; }

    public Func<Task>? AfterRead { get; set; }

    public Func<Task>? BeforeWrite { get; set; }

    /// <summary>Runs inside each delete of a hash or of fields, with the caller's token, before the delete applies.</summary>
    public Func<CancellationToken, Task>? InFlight { get; set; }

    /// <summary>What a create answers instead of looking at the store, when set; nothing is stored.</summary>
    public AddResult? CreateOverride { get; set; }

    /// <summary>Thrown by a create only.</summary>
    public Exception? CreateFailure { get; set; }

    public int Creates { get; private set; }

    public Action? OnGap { get; set; }

    public Action? OnKeyChanged { get; set; }

    public Action? BeforeClear { get; set; }

    /// <summary>A fill is not sent, whatever the store holds.</summary>
    public bool RefusesFill { get; set; }

    public int Reads { get; private set; }

    public int Writes { get; private set; }

    public int Removes { get; private set; }

    public int FieldRemoves { get; private set; }

    public int ConditionalSets { get; private set; }

    public int ConditionalRemoves { get; private set; }

    public int Refreshes { get; private set; }

    public int Fills { get; private set; }

    public int Clears { get; private set; }

    public string[]? LastFields { get; private set; }

    public string[]? LastRemovedFields { get; private set; }

    public HashWriteOptions? LastOptions { get; private set; }

    public CacheExpiry? LastConditionalExpiry { get; private set; }

    public CacheExpiry LastRefreshExpiry { get; private set; }

    public bool? LastRefreshHadMetadataForm { get; private set; }

    public IDictionary<string, string?>? LastRefreshMetadata { get; private set; }

    public IReadOnlyList<string> Log
    {
        get
        {
            lock (_log)
            {
                return [.. _log];
            }
        }
    }

    public async ValueTask<HashRead<Item>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        Reads++;
        ThrowIfFailing();
        LastFields = fields;
        Note($"read:{key}");
        var hash = Lookup(key);
        var kind = ReadOverride ?? (hash is null ? ReadOutcome.Absent : ReadOutcome.Found);
        if (AfterRead is { } gate)
        {
            await gate().ConfigureAwait(false);
        }

        if (kind != ReadOutcome.Found || hash is null)
        {
            return HashRead<Item>.Of(kind == ReadOutcome.Found ? ReadOutcome.Absent : kind) with { NotAsked = NotAsked };
        }

        if (hash.CachedEmpty)
        {
            return new HashRead<Item>(ReadOutcome.Absent, null, hash.Expiration, hash.Metadata) { Stops = true };
        }

        var found = new HashRead<Item>(kind, new Dictionary<string, Item?>(hash.Fields), hash.Expiration, hash.Metadata);
        return fields is null ? found : found.Only(fields);
    }

    public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken)
    {
        Note($"contains:{key}");
        return ValueTask.FromResult(ContainsAnswer ?? (Lookup(key) is not null ? true : null));
    }

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken)
    {
        Note($"expire:{key}");
        return ValueTask.FromResult(ReportedExpiry ?? Lookup(key)?.Expiration);
    }

    public async ValueTask<WriteResult> SetAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        Writes++;
        ThrowIfFailing();
        LastOptions = options;
        Note($"set:{key}:{options.Mode}");
        if (BeforeWrite is { } gate)
        {
            await gate().ConfigureAwait(false);
        }

        await Task.Yield();
        return Result(Apply(WriteOutcome, () => Put(key, fields, options)));
    }

    public async ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken)
    {
        Removes++;
        ThrowIfFailing();
        Note($"remove:{key}");
        if (InFlight is { } inFlight)
        {
            await inFlight(cancellationToken).ConfigureAwait(false);
        }

        await Task.Yield();
        return Result(Apply(WriteOutcome, () => Drop(key)));
    }

    public async ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken)
    {
        FieldRemoves++;
        ThrowIfFailing();
        LastRemovedFields = fields;
        Note($"fields:{key}");
        if (InFlight is { } inFlight)
        {
            await inFlight(cancellationToken).ConfigureAwait(false);
        }

        await Task.Yield();
        return Result(Apply(WriteOutcome, () => DropFields(key, fields)));
    }

    public async ValueTask<WriteResult> SetFieldsIfAsync(string key, string guardField, Item? guardValue, IDictionary<string, Item?> fields, HashWriteOptions options, CancellationToken cancellationToken)
    {
        ConditionalSets++;
        ThrowIfFailing();
        LastOptions = options;
        Note($"setif:{key}");
        if (BeforeWrite is { } gate)
        {
            await gate().ConfigureAwait(false);
        }

        await Task.Yield();
        return Conditional(key, guardField, guardValue, () => Put(key, fields, options with { Mode = HashCacheSetOption.HashReplace }));
    }

    public async ValueTask<WriteResult> RemoveIfAsync(string key, string guardField, Item? guardValue, CancellationToken cancellationToken)
    {
        ConditionalRemoves++;
        ThrowIfFailing();
        Note($"removeif:{key}");
        if (InFlight is { } inFlight)
        {
            await inFlight(cancellationToken).ConfigureAwait(false);
        }

        await Task.Yield();
        return Conditional(key, guardField, guardValue, () => Drop(key));
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        LastRefreshHadMetadataForm = false;
        return Refresh(key, expiry, null);
    }

    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata, CancellationToken cancellationToken)
    {
        LastRefreshHadMetadataForm = true;
        return Refresh(key, expiry, metadata);
    }

    public async ValueTask<WriteResult> FillAsync(string key, IDictionary<string, Item?> fields, HashWriteOptions options, HashFillBox<Item>? stored, CancellationToken cancellationToken)
    {
        Fills++;
        if (RefusesFill)
        {
            return WriteOutcome.NotSent;
        }

        if (Lookup(key) is { } existing)
        {
            if (stored is not null)
            {
                stored.Lost = true;
                stored.Stored = new Dictionary<string, Item?>(existing.Fields);
            }

            return WriteOutcome.NotSent;
        }

        return await SetAsync(key, fields, options, cancellationToken);
    }

    public Task SettledAsync(string key) => Settled?.Invoke(key) ?? PathClientTasks.NoPendingRetry;

    public void Gap() => OnGap?.Invoke();

    public void KeyChanged(string key) => OnKeyChanged?.Invoke();

    async ValueTask<SourceRead<IDictionary<string, Item?>>> ISourceHashCache<Item>.GetAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var read = await ReadAsync(key, fields, cancellationToken).ConfigureAwait(false);
        return read.Kind switch
        {
            ReadOutcome.Found => SourceRead<IDictionary<string, Item?>>.Found(read.Fields!),
            ReadOutcome.Unreadable => SourceRead<IDictionary<string, Item?>>.Unreadable,
            ReadOutcome.Unavailable => SourceRead<IDictionary<string, Item?>>.Unavailable,
            _ => SourceRead<IDictionary<string, Item?>>.Absent,
        };
    }

    ValueTask<WriteResult> ISourceHashCache<Item>.SetAsync(string key, IDictionary<string, Item?> fields, HashCacheSetOption mode, CacheExpiry expiry, CancellationToken cancellationToken) =>
        SetAsync(key, fields, new HashWriteOptions(mode, expiry.Deadline), cancellationToken);

    public async ValueTask<AddResult> TryAddAsync(string key, IDictionary<string, Item?> fields, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        Creates++;
        ThrowIfFailing();
        if (CreateFailure is { } failure)
        {
            throw failure;
        }

        var options = new HashWriteOptions(HashCacheSetOption.KeyReplace, expiry.Deadline);
        LastOptions = options;
        Note($"create:{key}");
        if (BeforeWrite is { } gate)
        {
            await gate().ConfigureAwait(false);
        }

        await Task.Yield();
        lock (store)
        {
            if (CreateOverride is { } scripted)
            {
                return scripted;
            }

            if (Lookup(key) is not null)
            {
                return AddResult.FromOutcome(AddOutcome.Exists);
            }

            return Apply(WriteOutcome, () => Put(key, fields, options)) switch
            {
                WriteOutcome.Committed => AddResult.FromOutcome(AddOutcome.Added),
                WriteOutcome.NotSent => AddResult.FromOutcome(AddOutcome.NotSent),
                _ => new AddResult(AddOutcome.Unknown, SettleWithin),
            };
        }
    }

    ValueTask<WriteResult> ISourceHashCache<Item>.SetFieldsIfFieldEqualsAsync(string key, string guardField, Item? guardValue, IDictionary<string, Item?> fields, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        LastConditionalExpiry = expiry;
        return SetFieldsIfAsync(key, guardField, guardValue, fields, new HashWriteOptions(HashCacheSetOption.HashReplace, expiry.Deadline == DateTimeOffset.MaxValue ? null : expiry.Deadline) { Persist = expiry.Deadline == DateTimeOffset.MaxValue }, cancellationToken);
    }

    ValueTask<WriteResult> ISourceHashCache<Item>.RemoveIfFieldEqualsAsync(string key, string guardField, Item? guardValue, CancellationToken cancellationToken) =>
        RemoveIfAsync(key, guardField, guardValue, cancellationToken);

    public ValueTask ClearAsync(CancellationToken cancellationToken)
    {
        Clears++;
        BeforeClear?.Invoke();
        lock (store)
        {
            store.Clear();
        }

        return ValueTask.CompletedTask;
    }

    public void Dispose() => Disposed = true;

    private ValueTask<WriteResult> Refresh(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata)
    {
        Refreshes++;
        LastRefreshExpiry = expiry;
        LastRefreshMetadata = metadata;
        Note($"refresh:{key}");
        var outcome = Apply(WriteOutcome, () => Renew(key, expiry, metadata));
        return ValueTask.FromResult(Lookup(key) is null && outcome == WriteOutcome.Committed ? WriteOutcome.NotSent : Result(outcome));
    }

    private void Renew(string key, CacheExpiry expiry, IDictionary<string, string?>? metadata)
    {
        if (Lookup(key) is { } hash)
        {
            hash.Expiration = expiry.Deadline ?? (expiry.Relative is { } span ? clock.GetUtcNow() + span : null);
            if (LastRefreshHadMetadataForm == true)
            {
                hash.Metadata = metadata;
            }
        }
    }

    // The guard is read and the effect applied under one lock, as one script does. A condition that does not hold is an answer with nothing applied.
    private WriteResult Conditional(string key, string guardField, Item? guardValue, Action effect)
    {
        if (ConditionalUnavailable)
        {
            return new WriteResult(WriteOutcome.NotSent) { ConditionUnavailable = true };
        }

        if (WriteOutcome != WriteOutcome.Committed && !(WriteOutcome == WriteOutcome.Unknown && UnknownLands))
        {
            return Result(WriteOutcome);
        }

        lock (store)
        {
            if (Lookup(key) is not { } hash || !hash.Fields.TryGetValue(guardField, out var held) || !Equals(held, guardValue))
            {
                return new WriteResult(WriteOutcome.NotSent) { ConditionNotMet = true };
            }

            effect();
        }

        return Result(WriteOutcome);
    }

    private void ThrowIfFailing()
    {
        if (Failure is { } failure)
        {
            throw failure;
        }
    }

    private WriteResult Result(WriteOutcome outcome) => outcome == WriteOutcome.Unknown && SettleWithin is { } within ? WriteResult.UnknownWithin(within) : outcome;

    private WriteOutcome Apply(WriteOutcome outcome, Action action)
    {
        if (outcome == WriteOutcome.Committed || (outcome == WriteOutcome.Unknown && UnknownLands))
        {
            action();
        }

        return outcome;
    }

    private StoredHash? Lookup(string key)
    {
        lock (store)
        {
            return store.TryGetValue(key, out var hash) && (hash.Expiration is null || hash.Expiration > clock.GetUtcNow()) ? hash : null;
        }
    }

    // A life that counts from the send is counted from the clock when the write is applied.
    private DateTimeOffset? DeadlineOf(HashWriteOptions options) => options.Relative is { } span ? clock.GetUtcNow() + span : options.Deadline;

    private void Put(string key, IDictionary<string, Item?> fields, HashWriteOptions options)
    {
        lock (store)
        {
            if (options.Mode == HashCacheSetOption.HashReplace && store.TryGetValue(key, out var existing))
            {
                foreach (var (name, value) in fields)
                {
                    existing.Fields[name] = value;
                }

                existing.Expiration = options.Persist ? null : DeadlineOf(options) ?? existing.Expiration;
                return;
            }

            store[key] = new StoredHash { Fields = [with(fields)], Expiration = DeadlineOf(options), Metadata = options.Metadata };
        }
    }

    private void Drop(string key)
    {
        lock (store)
        {
            store.Remove(key);
        }
    }

    private void DropFields(string key, string[] fields)
    {
        lock (store)
        {
            if (store.TryGetValue(key, out var hash))
            {
                foreach (var field in fields)
                {
                    hash.Fields.Remove(field);
                }
            }
        }
    }

    private void Note(string entry)
    {
        lock (_log)
        {
            _log.Add(entry);
        }
    }
}
