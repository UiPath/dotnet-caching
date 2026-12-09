namespace UiPath.Caching.Migration.Tests.Support;

internal sealed class TestEntry<T>(T? value, DateTimeOffset expiration) : ICacheEntry<T?>
{
    public DateTimeOffset Expiration { get; } = expiration;

    public IDictionary<string, string?>? Metadata => null;

    public T? Value { get; } = value;

    object? ICacheEntry.Value => Value;

    public bool Found => Expiration > DateTimeOffset.MinValue;

    public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
        new TestEntry<T>(Value, expiration ?? Expiration);
}

#pragma warning disable CS0067
internal sealed class FakeConnection : IConnectionState
{
    public event EventHandler? OnConnectionFailed;

    public event EventHandler? OnConnectionRestored;

    public event EventHandler? OnReconnected;

    public bool IsConnected { get; set; } = true;
}
#pragma warning restore CS0067

/// <summary>The library cache as a script: a read answers a value, a <see cref="SnapshotOutcome"/> or nothing (absent), and a write answers a <see cref="StoreOutcome"/>.</summary>
internal sealed class FakeMigrationCache(TimeProvider? clock = null) : IMigrationCache, IFrameTier, IWriteNotes
{
    /// <summary>Returned by <see cref="Read"/> for a key that holds a cached null.</summary>
    public static readonly object StoredNull = new();

    /// <summary>The double stands for a Redis tier that has met no windowed frame and keeps bounds.</summary>
    public bool MetWindowedFrame => false;

    public bool KeepsBounds => true;

    public TimeProvider? ObservedClock => null;

    public Func<CacheKey, CancellationToken, Task<object?>> Read { get; set; } = (_, _) => Task.FromResult<object?>(null);

    public Func<CacheKey, CancellationToken, Task<StoreOutcome>> Write { get; set; } = (_, _) => Task.FromResult(StoreOutcome.Committed);

    public Func<CacheKey, CancellationToken, Task<AddOutcome>> Create { get; set; } = (_, _) => Task.FromResult(AddOutcome.Added);

    public List<CacheKey> Keys { get; } = [];

    /// <summary>How long a noted write may still land; null while this cache keeps no note.</summary>
    public TimeSpan? NoteWindow { get; set; }

    /// <summary>Each write and removal the cache was asked to note, as the key, whether it was a removal and the policy it was noted under.</summary>
    public List<(string Key, bool Removal, CachePolicy? Policy)> Noted { get; } = [];

    /// <summary>The source of the policy each note asks for again when it is sent.</summary>
    public List<Func<WriteHold>> Holds { get; } = [];

    /// <summary>What each note was given to tell the peers when its write lands, in order.</summary>
    public List<Func<ValueTask>?> Landed { get; } = [];

    /// <summary>The policy each read was given, in order.</summary>
    public List<CachePolicy?> ReadPolicies { get; } = [];

    /// <summary>The policy each write was given, in order.</summary>
    public List<CachePolicy?> WritePolicies { get; } = [];

    /// <summary>The policy each create was given, in order.</summary>
    public List<CachePolicy?> CreatePolicies { get; } = [];

    private DateTimeOffset Expiration => clock?.ToDateTimeOffset(TimeSpan.FromMinutes(1)) ?? DateTimeOffset.MaxValue;

    TimeSpan? IWriteNotes.NoteWrite<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token)
        where T : default
    {
        Noted.Add((cacheKey.Name, false, policy));
        Holds.Add(current);
        Landed.Add(landed);
        return NoteWindow;
    }

    TimeSpan? IWriteNotes.NoteRemoval<T>(CacheKey cacheKey, CachePolicy? policy, Func<WriteHold> current, Func<ValueTask>? landed, CancellationToken token)
    {
        Noted.Add((cacheKey.Name, true, policy));
        Holds.Add(current);
        Landed.Add(landed);
        return NoteWindow;
    }

    public async ValueTask<SnapshotRead<T>> ReadSnapshotAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        Keys.Add(cacheKey);
        ReadPolicies.Add(policy);
        return await Read(cacheKey, token) switch
        {
            T typed => new SnapshotRead<T>(SnapshotOutcome.Found, new TestEntry<T>(typed, Expiration)),
            var stored when ReferenceEquals(stored, StoredNull) => new SnapshotRead<T>(SnapshotOutcome.Found, new TestEntry<T>(default, Expiration)),
            SnapshotOutcome outcome => new SnapshotRead<T>(outcome, null),
            _ => new SnapshotRead<T>(SnapshotOutcome.Absent, null),
        };
    }

    public async ValueTask<StoreOutcome> WriteAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        Keys.Add(cacheKey);
        WritePolicies.Add(policy);
        return await Write(cacheKey, token);
    }

    public async ValueTask<AddOutcome> TryCreateAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default)
    {
        Keys.Add(cacheKey);
        CreatePolicies.Add(policy);
        return await Create(cacheKey, token);
    }

    public async ValueTask<StoreOutcome> DeleteAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        Keys.Add(cacheKey);
        return await Write(cacheKey, token);
    }
}