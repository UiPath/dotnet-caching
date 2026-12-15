namespace UiPath.Caching.Migration.Tests.Support.SurfaceRules;

/// <summary>The arguments of one surface call, and how often its generator ran.</summary>
internal sealed class SurfaceProbe(string key, DateTimeOffset now)
{
    public const string MadeName = "made";

    public const string Field = "f";

    public const string State = "s";

    private int _runs;

    public static TimeSpan Life { get; } = TimeSpan.FromMinutes(5);

    public CacheKey Key { get; } = new(key);

    public DateTimeOffset At { get; } = now + Life;

    public Item Value { get; } = new("written");

    public int GeneratorRuns => Volatile.Read(ref _runs);

    public IDictionary<string, Item?> Fields => new Dictionary<string, Item?> { [Field] = Value };

    public Task<Item?> Make(CancellationToken token) => Task.FromResult<Item?>(Made(token));

    public Task<GeneratedValue<Item>> MakeExpiring(CancellationToken token) => Task.FromResult(new GeneratedValue<Item>(Made(token), At));

    public Task<KeyValuePair<string, Item?>[]> MakeMany(string[] states, CancellationToken token)
    {
        var made = Made(token);
        return Task.FromResult(states.Select(s => new KeyValuePair<string, Item?>(s, made)).ToArray());
    }

    public Task<IDictionary<string, Item?>> MakeHash(CancellationToken token) =>
        Task.FromResult<IDictionary<string, Item?>>(new Dictionary<string, Item?> { [Field] = Made(token) });

    private Item Made(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Interlocked.Increment(ref _runs);
        return new Item(MadeName);
    }
}
