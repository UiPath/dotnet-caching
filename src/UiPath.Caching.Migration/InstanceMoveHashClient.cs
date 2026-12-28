using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The path client of a hash cache in an instance move group: reads and writes go where the adopted state puts them, and each operation is admitted through the epoch gate.</summary>
internal sealed partial class InstanceMoveHashClient<T> : IHashPathClient<T>, IOriginCap
    where T : class
{
    private const string WrongType = "WRONGTYPE";

    private static readonly HashSnap Unanswered = HashSnap.Of(ReadOutcome.Unavailable);

    private readonly string _group;
    private readonly InstanceMoveCacheRequirements _cache;
    private readonly Func<string, string> _standardKey;
    private readonly IKeyMoveHashCodec<T> _codec;
    private readonly IInstanceMoveRuntime _runtime;
    private readonly TimeProvider _clock;
    private readonly Func<TimeSpan> _settleWithin;
    private readonly InstancePromotionOptions _promotion;
    private readonly InstanceMoveSteps _steps;
    private readonly InstanceRefusedReads _refused;

    /// <param name="holdAdmission">Takes over the unit of an operation whose outcome is unknown, for the window its command can still land in; without it the client releases the unit when the window ends.</param>
    internal InstanceMoveHashClient(
        string group,
        InstanceMoveCacheRequirements cache,
        Func<string, string> standardKey,
        IKeyMoveHashCodec<T> codec,
        IInstanceMoveRuntime runtime,
        TimeProvider clock,
        Func<TimeSpan> settleWithin,
        Action<string, TimeSpan, AdmittedUnit>? holdAdmission = null)
    {
        InstanceMoveClient<T>.RequireOwnConnections(runtime);
        _group = group;
        _cache = cache;
        _standardKey = standardKey;
        _codec = codec;
        _runtime = runtime;
        _refused = new(runtime.CommitCheck(group));
        _clock = clock;
        _settleWithin = settleWithin;
        _promotion = runtime.Promotion with { MaxHashFields = cache.MaxHashFields > 0 ? cache.MaxHashFields : InstancePromotionOptions.DefaultMaxHashFields };
        _steps = new(group, standardKey, runtime, clock, settleWithin, holdAdmission);
    }

    public TimeSpan? SettleWithin => _settleWithin();

    public bool Moving => _runtime.State(_group) is { } state && InstanceWritePrograms.Moving(state);

    public bool NoFallback => Moving;

    public bool KeepsStoredOnFill => true;

    internal InstanceMoveCacheRequirements Requirements => _cache;

    // A source the breaker does not admit answers a read as a miss, so the loads that run in its place are capped as the string client caps them.
    public bool TryEnterOrigin(out bool counted)
    {
        var breaker = _runtime.Breaker;
        if (_runtime.State(_group) is not { } state || !ReadsSource(state) || breaker.Admits())
        {
            counted = false;
            return true;
        }

        counted = breaker.TryEnterOrigin();
        return counted;
    }

    public Task<bool> WaitOriginAsync(TimeSpan wait, CancellationToken cancellationToken) => _runtime.Breaker.WaitOriginAsync(wait, cancellationToken);

    public void ExitOrigin() => _runtime.Breaker.ExitOrigin();

    // A read that finds the node behind the move, at a gate that lags its state or a witness under a newer identity, catches up once and reads again.
    public async ValueTask<HashRead<T>> ReadAsync(string key, string[]? fields, CancellationToken cancellationToken)
    {
        var logical = _standardKey(key);
        try
        {
            var caughtUp = false;
            while (true)
            {
                var snap = Unanswered;
                StateRecord? under = null;
                WitnessReadFailures? failures = null;
                var view = _runtime.State(_group);
                var behind = _refused.Holds(view);
                if (!behind)
                {
                    using var admission = _runtime.AdmitRead(_group);
                    if (admission is null)
                    {
                        behind = MayCatchUp();
                    }
                    else
                    {
                        under = _refused.ReadUnder(view, admission.State);
                        failures = FailuresFor(under);
                        snap = await SnapAsync(logical, under, failures, cancellationToken).ConfigureAwait(false);
                        behind = NoteRefused(under, failures);
                    }
                }

                if (caughtUp || snap.Kind != ReadOutcome.Unavailable || !behind)
                {
                    return Answer(HashReads<T>.Interpret(snap, _codec, authoritativeNull: true, fields), fields, under, failures);
                }

                caughtUp = true;
                await _refused.CatchUpAsync(_runtime, _group, logical, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            return HashRead<T>.Of(ReadOutcome.Unavailable);
        }
    }

    public async ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken)
    {
        var read = await ReadAsync(key, null, cancellationToken).ConfigureAwait(false);
        return read.Kind switch
        {
            ReadOutcome.Found or ReadOutcome.Unreadable => true,
            ReadOutcome.Absent => false,
            _ => throw new CacheUnavailableException($"The instance move could not answer a presence check of a hash in group '{_group}'."),
        };
    }

    public async ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null || _steps.PlainTargetOf(admission, key, cancellationToken, reads: true) is not { } target)
        {
            return null;
        }

        try
        {
            return await target.Reads.PlainTimeToLiveAsync(target.Data).ConfigureAwait(false) is { } left ? _clock.GetUtcNow() + left : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _steps.NoteSourceFailure(ex, target.Side);
            return null;
        }
    }

    // The source is read in every state but a forward done, where the cache lives on the destination.
    private static bool ReadsSource(StateRecord state) => !(state.State == KeyMoveStates.Done && state.Direction != MoverPasses.Reverse);

    private static bool ReadsBothCopies(StateRecord state) =>
        state.State != KeyMoveStates.Off && (state.Direction == MoverPasses.Reverse || state.State is KeyMoveStates.Copying or KeyMoveStates.Copied);

    private static bool IsWrongType(RedisServerException exception) => exception.Message.Contains(WrongType, StringComparison.OrdinalIgnoreCase);

    private static HashRead<T> Answer(HashRead<T> read, string[]? fields, StateRecord? under, WitnessReadFailures? failures)
    {
        if (read.Kind is ReadOutcome.Absent or ReadOutcome.Unreadable && failures is not null)
        {
            return read with { Evidence = failures.MissUnder(under!) };
        }

        return fields is null ? read : read.Only(fields);
    }

    // A witness read, or a no-origin miss on the source of a moving state, notes a newer identity on the records; other reads need no note.
    private WitnessReadFailures? FailuresFor(StateRecord state) =>
        ReadsBothCopies(state) || InstanceSourceMiss.Checked(state, _cache.NoOrigin) ? new WitnessReadFailures() : null;

    // An unanswered read is behind the move when the records refused its identity, now or under the same pending state before, or when its gate lags the adopted state.
    private bool NoteRefused(StateRecord state, WitnessReadFailures? failures)
    {
        if (failures?.IdentityMoved != true)
        {
            return false;
        }

        _refused.Refused(state, _runtime.State(_group));
        return true;
    }

    // A read the node cannot admit catches up when the node holds a state its gate lags, or has not read the state yet.
    private bool MayCatchUp() => _runtime.State(_group) is not null || _runtime.Unanswered(_group);

    private Task<HashSnap> SnapAsync(string logical, StateRecord state, WitnessReadFailures? failures, CancellationToken cancellationToken)
    {
        if (!ReadsSource(state))
        {
            return PlainSnapAsync(RecordSide.Dst, logical, null);
        }

        if (ReadsBothCopies(state))
        {
            return BothSnapAsync(logical, state, failures ?? new WitnessReadFailures(), cancellationToken);
        }

        return failures is null ? PlainSnapAsync(RecordSide.Src, logical, _runtime.Breaker) : CheckedSourceSnapAsync(logical, state, failures);
    }

    private async Task<HashSnap> CheckedSourceSnapAsync(string logical, StateRecord state, WitnessReadFailures failures)
    {
        var snap = await PlainSnapAsync(RecordSide.Src, logical, _runtime.Breaker).ConfigureAwait(false);
        if (snap.Kind != ReadOutcome.Absent)
        {
            return snap;
        }

        return await InstanceSourceMiss.StandsAsync(_runtime, _group, logical, state, failures).ConfigureAwait(false) ? snap : Unanswered;
    }

    // The witness read of both copies, in hash form: the destination copy wins, and a destination that holds only effects is a delete.
    private async Task<HashSnap> BothSnapAsync(string logical, StateRecord state, WitnessReadFailures failures, CancellationToken cancellationToken)
    {
        if (!state.Durable)
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }

        if (!_runtime.Breaker.Admits())
        {
            return SourceDownSnap();
        }

        var blob = await _runtime.Witness.TryReadAsync(_group, logical, state, failures, cancellationToken, WitnessData.Hash).ConfigureAwait(false);
        if (failures.SourceUnanswered)
        {
            _runtime.Breaker.Failed();
        }

        if (blob is not { } held)
        {
            return HashSnap.Of(ReadOutcome.Unavailable);
        }

        if (held.IsNull)
        {
            return HashSnap.Of(ReadOutcome.Absent);
        }

        var (entries, ttl) = InstanceHashBlob.Decode(held);
        return new HashSnap(ReadOutcome.Found, entries, ttl, _clock.GetUtcNow(), entries.Length);
    }

    // One transaction on the side that holds the cache; the breaker is asked before a source read, and told when the source did not answer.
    private async Task<HashSnap> PlainSnapAsync(RecordSide side, string logical, InstanceSourceBreaker? breaker)
    {
        if (breaker is not null && !breaker.Admits())
        {
            return SourceDownSnap();
        }

        var witness = _runtime.Witness;
        try
        {
            var (entries, left) = await witness.ScriptsOf(side).PlainHashGetAsync(witness.Effect(_group, logical, side).Data).ConfigureAwait(false);
            return Snap(entries, left);
        }
        catch (RedisServerException ex) when (IsWrongType(ex))
        {
            return HashSnap.Of(ReadOutcome.Unreadable);
        }
        catch (Exception ex) when (ex is RedisConnectionException or TimeoutException)
        {
            breaker?.Failed();
            throw;
        }
    }

    private HashSnap Snap(HashEntry[] entries, TimeSpan? left)
    {
        if (entries.Length == 0)
        {
            return HashSnap.Of(ReadOutcome.Absent);
        }

        var life = left is { } span ? (long)Math.Ceiling(span.TotalMilliseconds) : -1;
        return new HashSnap(ReadOutcome.Found, entries, life, _clock.GetUtcNow(), entries.Length);
    }

    // A source the breaker does not admit: a miss for a cache with an origin, whose loads the router caps, and no answer for one without.
    private HashSnap SourceDownSnap() => HashSnap.Of(_cache.NoOrigin ? ReadOutcome.Unavailable : ReadOutcome.Absent);
}
