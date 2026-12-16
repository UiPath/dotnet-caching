namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The operator's report on whether the source of an instance move may be stopped (<c>src_retired</c>): <c>lswept</c> and <c>rel</c> stored, every fresh advert retired from the source for the whole soak, a source inventory with no set and no stream key, and no dependency without another destination.</summary>
internal sealed class InstanceDecommission
{
    internal const string NotSwept = "lswept";
    internal const string NotReleased = "rel";
    internal const string NoFreshAdvert = "no_fresh_advert";
    internal const string NotRetiredPrefix = "sx:";
    internal const string Soaking = "soak";
    internal const string SetsLeft = "inventory_sets";
    internal const string StreamsLeft = "inventory_streams";
    internal const string DependencyPrefix = "dependency:";

    private readonly string _group;
    private readonly TimeSpan _retireSoak;
    private readonly TimeSpan _observeGap;
    private readonly TimeProvider _time;
    private string? _soakId;
    private long _since;
    private long? _last;

    public InstanceDecommission(string group, TimeSpan retireSoak, TimeProvider time, TimeSpan? observeGap = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(group);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(retireSoak, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(observeGap ?? DefaultObserveGap, TimeSpan.Zero);
        _group = group;
        _retireSoak = retireSoak;
        _observeGap = observeGap ?? DefaultObserveGap;
        _time = time ?? throw new ArgumentNullException(nameof(time));
    }

    /// <summary>How long every fresh advert must show the retirement before the report says the source may be stopped.</summary>
    public static TimeSpan DefaultRetireSoak { get; } = TimeSpan.FromMinutes(10);

    /// <summary>The longest time between two readings that the soak spans unless the caller chooses another.</summary>
    public static TimeSpan DefaultObserveGap { get; } = TimeSpan.FromMinutes(1);

    /// <summary>Reads one round of evidence and reports what still holds the stop back; an empty list is <c>src_retired</c>.</summary>
    public InstanceDecommissionReport Observe(StateRecord? state, IReadOnlyList<NodeAdvert> fresh, InstanceInventory inventory, IReadOnlyList<string> blocking)
    {
        ArgumentNullException.ThrowIfNull(fresh);
        ArgumentNullException.ThrowIfNull(inventory);
        ArgumentNullException.ThrowIfNull(blocking);
        var waiting = new List<string>();
        var retired = Retired(state, fresh, waiting);
        var soaked = Soak(retired ? state!.Id : null);
        if (retired && soaked < _retireSoak)
        {
            waiting.Add(Soaking);
        }

        if (inventory.Sets != 0)
        {
            waiting.Add(SetsLeft);
        }

        if (inventory.Streams != 0)
        {
            waiting.Add(StreamsLeft);
        }

        waiting.AddRange(blocking.Select(dependency => DependencyPrefix + dependency));
        return new InstanceDecommissionReport(_group, waiting.Count == 0, soaked, waiting);
    }

    private bool Retired(StateRecord? state, IReadOnlyList<NodeAdvert> fresh, List<string> waiting)
    {
        if (state is not { Durable: true, State: KeyMoveStates.Done, Direction: MoverPasses.Forward } || state.Swept != state.Id)
        {
            waiting.Add(NotSwept);
        }

        if (state is null || state.Release.Length == 0)
        {
            waiting.Add(NotReleased);
        }

        if (fresh.Count == 0)
        {
            waiting.Add(NoFreshAdvert);
        }

        waiting.AddRange(fresh.Where(advert => !advert.RetiredFromSource(_group)).Select(advert => NotRetiredPrefix + advert.Node));
        return waiting.Count == 0;
    }

    private TimeSpan Soak(string? id)
    {
        var now = _time.GetTimestamp();
        var gap = _last is { } last && _time.GetElapsedTime(last, now) > _observeGap;
        _last = now;
        if (id is null)
        {
            _soakId = null;
            return TimeSpan.Zero;
        }

        if (_soakId != id || gap)
        {
            _soakId = id;
            _since = now;
        }

        return _time.GetElapsedTime(_since, now);
    }
}
