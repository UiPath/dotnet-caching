using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The path client of a cache in an instance move group: reads and writes go where the adopted state puts them, and each operation is admitted through the epoch gate.</summary>
internal sealed partial class InstanceMoveClient<T> : IPathClient<T>, IOriginCap
    where T : class
{
    private static readonly CompositeFormat SharedConnection = CompositeFormat.Parse("The instance move runtime sends the reads and the effects of the {0} instance on one connection, so a read would queue behind the replica wait of an effect: give each its own multiplexer.");

    private static readonly RecordSide[] Sides = [RecordSide.Src, RecordSide.Dst];

    private readonly string _group;
    private readonly InstanceMoveCacheRequirements _cache;
    private readonly Func<string, string> _standardKey;
    private readonly IKeyMoveCodec<T> _codec;
    private readonly IInstanceMoveRuntime _runtime;
    private readonly TimeProvider _clock;
    private readonly Func<TimeSpan> _settleWithin;
    private readonly InstanceMoveSteps _steps;
    private readonly InstanceRefusedReads _refused;

    /// <param name="holdAdmission">Takes over the unit of an operation whose outcome is unknown, for the window its command can still land in; without it the client releases the unit when the window ends.</param>
    internal InstanceMoveClient(
        string group, InstanceMoveCacheRequirements cache, Func<string, string> standardKey, IKeyMoveCodec<T> codec, IInstanceMoveRuntime runtime, TimeProvider clock, Func<TimeSpan> settleWithin, Action<string, TimeSpan, AdmittedUnit>? holdAdmission = null)
    {
        RequireOwnConnections(runtime);
        _group = group;
        _cache = cache;
        _standardKey = standardKey;
        _codec = codec;
        _runtime = runtime;
        _refused = new(runtime.CommitCheck(group));
        _clock = clock;
        _settleWithin = settleWithin;
        _steps = new(group, standardKey, runtime, clock, settleWithin, holdAdmission);
    }

    public TimeSpan? SettleWithin => _settleWithin();

    public bool Moving => _runtime.State(_group) is { } state && InstanceWritePrograms.Moving(state);

    public bool NoFallback => Moving;

    public bool NoOrigin => _cache.NoOrigin;

    public bool ReadsMany => InstanceAdmission.ReadState(_runtime.State(_group)) is { } state && (InstanceWritePrograms.PlainSide(state) is not null || SamplesMany(state));

    internal InstanceMoveCacheRequirements Requirements => _cache;

    // A read that finds the node behind the move, at a gate that lags its state or a witness under a newer identity, catches up once and reads again.
    public async ValueTask<PathRead<T>> ReadAsync(string key, CancellationToken cancellationToken)
    {
        var logical = _standardKey(key);
        try
        {
            var caughtUp = false;
            while (true)
            {
                RedisValue? bytes = null;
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
                        bytes = await ReadBytesAsync(logical, under, failures, cancellationToken).ConfigureAwait(false);
                        behind = NoteRefused(under, failures);
                    }
                }

                if (bytes is { } read)
                {
                    return WithEvidence(Interpret(read), under, failures);
                }

                if (caughtUp || !behind)
                {
                    return PathRead<T>.Of(ReadOutcome.Unavailable);
                }

                caughtUp = true;
                await _refused.CatchUpAsync(_runtime, _group, logical, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }
    }

    // One command where one server answers alone, one script per side where two copies do. A node behind the move answers null: the single reads catch it up.
    public async ValueTask<PathRead<T>[]?> TryReadManyAsync(string[] keys, CancellationToken cancellationToken)
    {
        var view = _runtime.State(_group);
        if (_refused.Holds(view))
        {
            return null;
        }

        PathRead<T>?[]? covered;
        using (var admission = _runtime.AdmitRead(_group))
        {
            if (admission is null)
            {
                return null;
            }

            var state = _refused.ReadUnder(view, admission.State);
            if (InstanceWritePrograms.PlainSide(state) is { } side)
            {
                return await TryReadPlainManyAsync(side, keys).ConfigureAwait(false);
            }

            covered = SamplesMany(state) ? await ReadCoveredAsync(keys, state, cancellationToken).ConfigureAwait(false) : null;
        }

        return covered is null ? null : await ReadOthersAsync(keys, covered, cancellationToken).ConfigureAwait(false);
    }

    public bool TryEnterOrigin(out bool counted)
    {
        var breaker = _runtime.Breaker;
        if (!ReadsSource(_runtime.State(_group)) || breaker.Admits())
        {
            counted = false;
            return true;
        }

        counted = breaker.TryEnterOrigin();
        return counted;
    }

    public Task<bool> WaitOriginAsync(TimeSpan wait, CancellationToken cancellationToken) => _runtime.Breaker.WaitOriginAsync(wait, cancellationToken);

    public void ExitOrigin() => _runtime.Breaker.ExitOrigin();

    public ValueTask<WriteResult> SetAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (deadline is { } at && at <= _clock.GetUtcNow())
        {
            return RemoveAsync(key, cancellationToken);
        }

        return WriteAsync(key, _codec.Encode(value), deadline, cancellationToken);
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
        WriteAsync(key, RedisValue.Null, null, cancellationToken);

    internal static void RequireOwnConnections(IInstanceMoveRuntime runtime)
    {
        var shared = Sides.Where(side => ReferenceEquals(runtime.Witness.ConnectionOf(side), runtime.Writer.ScriptsOf(side).Multiplexer)).Cast<RecordSide?>().FirstOrDefault();
        if (shared is { } sharedSide)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, SharedConnection, sharedSide));
        }
    }

    /// <summary>The state the node adopted for the group, from memory; null when none is known.</summary>
    internal StateRecord? AdoptedState() => _runtime.State(_group);

    private static bool FillsOnSource(StateRecord? state) =>
        state is { Direction: not MoverPasses.Reverse, State: KeyMoveStates.Preparing or KeyMoveStates.Switching };

    // The source is read in every state but a forward done, where the cache lives on the destination.
    private static bool ReadsSource(StateRecord? state) => state is not null && !(state.State == KeyMoveStates.Done && state.Direction != MoverPasses.Reverse);

    private static bool ReadsBothCopies(StateRecord state) =>
        state.State != KeyMoveStates.Off && (state.Direction == MoverPasses.Reverse || state.State is KeyMoveStates.Copying or KeyMoveStates.Copied);

    private static PathRead<T> WithEvidence(PathRead<T> read, StateRecord? under, WitnessReadFailures? failures) =>
        read.Kind == ReadOutcome.Found || failures is null ? read : read with { Evidence = failures.MissUnder(under!) };

    // A read or a write the node cannot admit catches up when the node holds a state its gate lags, or has not read the state yet.
    private bool MayCatchUp() => _runtime.State(_group) is not null || _runtime.Unanswered(_group);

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

    private bool SamplesMany(StateRecord state) => state.Durable && ReadsBothCopies(state) && _runtime.Witness.SamplesMany;

    private async Task<PathRead<T>[]?> TryReadPlainManyAsync(RecordSide side, string[] keys)
    {
        var breaker = side == RecordSide.Src ? _runtime.Breaker : null;
        if (breaker?.Admits() == false)
        {
            return null;
        }

        var reads = new PathRead<T>[keys.Length];
        var failures = await ReadPlainManyAsync(side, [.. keys.Select(_standardKey)], reads).ConfigureAwait(false);
        if (failures.Any(failure => failure is RedisConnectionException or TimeoutException))
        {
            breaker?.Failed();
        }

        // A server that refuses the command may still allow a GET, or refuse only one of the keys.
        return failures.Any(failure => failure is not null && RedisUtils.IsServerRefusal(failure)) ? null : reads;
    }

    // Null at the place of a key whose copies do not cover each other or whose script was refused; null in all while the breaker does not admit the source.
    private async Task<PathRead<T>?[]?> ReadCoveredAsync(string[] keys, StateRecord state, CancellationToken cancellationToken)
    {
        if (!_runtime.Breaker.Admits())
        {
            return null;
        }

        var failures = new WitnessReadFailures();
        var answers = await _runtime.Witness.TryReadManyAsync(_group, Array.ConvertAll(keys, key => _standardKey(key)), state, failures, cancellationToken).ConfigureAwait(false);
        if (failures.SourceUnanswered)
        {
            _runtime.Breaker.Failed();
        }

        return Array.ConvertAll(answers, answer => answer is { } read ? InterpretCovered(read, state) : (PathRead<T>?)null);
    }

    private PathRead<T> InterpretCovered(WitnessRead read, StateRecord state)
    {
        if (read.Value is not { } value)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        var path = Interpret(value);
        return path.Kind == ReadOutcome.Found ? path : WithEvidence(path, state, new WitnessReadFailures { Evidence = read.Evidence });
    }

    // The single read decides alone for a key the batch left open: it may confirm, repair or catch up.
    private async Task<PathRead<T>[]> ReadOthersAsync(string[] keys, PathRead<T>?[] covered, CancellationToken cancellationToken) =>
        await Task.WhenAll(covered.Select((read, i) => read is { } answer ? Task.FromResult(answer) : ReadAsync(keys[i], cancellationToken).AsTask())).ConfigureAwait(false);

    // Null when the read cannot be answered: a state that is not durable, a side that did not answer, a source the breaker does not admit for a cache with no origin, or records under a newer identity.
    private Task<RedisValue?> ReadBytesAsync(string logical, StateRecord state, WitnessReadFailures? failures, CancellationToken cancellationToken)
    {
        if (!ReadsSource(state))
        {
            return ReadPlainAsync(RecordSide.Dst, logical, null);
        }

        if (ReadsBothCopies(state))
        {
            return ReadBothAsync(logical, state, failures ?? new WitnessReadFailures(), cancellationToken);
        }

        return failures is null ? ReadPlainAsync(RecordSide.Src, logical, _runtime.Breaker) : ReadCheckedSourceAsync(logical, state, failures);
    }

    private async Task<RedisValue?> ReadCheckedSourceAsync(string logical, StateRecord state, WitnessReadFailures failures)
    {
        var value = await ReadPlainAsync(RecordSide.Src, logical, _runtime.Breaker).ConfigureAwait(false);
        if (value is not { IsNull: true })
        {
            return value;
        }

        return await InstanceSourceMiss.StandsAsync(_runtime, _group, logical, state, failures).ConfigureAwait(false) ? value : null;
    }

    private async Task<RedisValue?> ReadBothAsync(string logical, StateRecord state, WitnessReadFailures failures, CancellationToken cancellationToken)
    {
        if (!state.Durable)
        {
            return null;
        }

        if (!_runtime.Breaker.Admits())
        {
            return SourceDownRead();
        }

        var value = await _runtime.Witness.TryReadAsync(_group, logical, state, failures, cancellationToken).ConfigureAwait(false);
        if (failures.SourceUnanswered)
        {
            _runtime.Breaker.Failed();
        }

        return value;
    }

    // The breaker is asked before a source read, and told when the source did not answer.
    private async Task<RedisValue?> ReadPlainAsync(RecordSide side, string logical, InstanceSourceBreaker? breaker)
    {
        if (breaker is not null && !breaker.Admits())
        {
            return SourceDownRead();
        }

        var witness = _runtime.Witness;
        try
        {
            return await witness.ScriptsOf(side).PlainGetAsync(witness.Effect(_group, logical, side).Data).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisConnectionException or TimeoutException)
        {
            breaker?.Failed();
            throw;
        }
    }

    // One command per slot of a cluster, one in all elsewhere. Gives the failure of each command, null for one that was answered.
    private async Task<Exception?[]> ReadPlainManyAsync(RecordSide side, string[] logical, PathRead<T>[] reads)
    {
        var witness = _runtime.Witness;
        var scripts = witness.ScriptsOf(side);
        if (witness.SlotGroups(side, logical) is not { } groups)
        {
            return [await ReadSlotAsync(scripts, logical, null, reads).ConfigureAwait(false)];
        }

        return await Task.WhenAll(groups.Select(group => ReadSlotAsync(scripts, logical, group, reads))).ConfigureAwait(false);
    }

    // The keys at the given positions, or all of them. A command that fails leaves its own keys with no answer and gives its failure.
    private async Task<Exception?> ReadSlotAsync(MoveScripts scripts, string[] logical, int[]? positions, PathRead<T>[] reads)
    {
        var data = new RedisKey[positions?.Length ?? logical.Length];
        for (var i = 0; i < data.Length; i++)
        {
            data[i] = logical[positions?[i] ?? i];
        }

        RedisValue[]? values = null;
        Exception? failure = null;
        try
        {
            values = await scripts.PlainGetManyAsync(data).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            failure = ex;
        }

        for (var i = 0; i < data.Length; i++)
        {
            reads[positions?[i] ?? i] = values is null ? PathRead<T>.Of(ReadOutcome.Unavailable) : Interpret(values[i]);
        }

        return failure;
    }

    // A source the breaker does not admit: a miss for a cache with an origin, whose loads are capped, and no answer for one without.
    private RedisValue? SourceDownRead() => _cache.NoOrigin ? (RedisValue?)null : RedisValue.Null;

    private PathRead<T> Interpret(RedisValue value)
    {
        if (value.IsNull)
        {
            return PathRead<T>.Of(ReadOutcome.Absent);
        }

        Decoded<T> decoded;
        try
        {
            decoded = _codec.Decode((byte[]?)value ?? []);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return PathRead<T>.Of(ReadOutcome.Unreadable);
        }

        return decoded.Class switch
        {
            DecodeClass.Null or DecodeClass.Expired => PathRead<T>.Of(ReadOutcome.Absent),
            DecodeClass.Unreadable => PathRead<T>.Of(ReadOutcome.Unreadable),
            _ when decoded.Value is null => PathRead<T>.Of(ReadOutcome.Unreadable),
            _ => new PathRead<T>(ReadOutcome.Found, decoded.Value, null),
        };
    }

    // A deadline that passed makes the write a delete.
    private (RedisValue Value, long Lifetime) Until(DateTimeOffset? deadline, RedisValue value)
    {
        if (deadline is not { } at)
        {
            return (value, MoveScripts.NoExpiry);
        }

        var left = (long)Math.Ceiling((at - _clock.GetUtcNow()).TotalMilliseconds);
        return left > 0 ? (value, left) : (RedisValue.Null, MoveScripts.NoExpiry);
    }

    // A write that a stage change stopped waits for the new state and runs again as a new one.
    private async ValueTask<WriteResult> WriteAsync(string key, RedisValue value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        InstanceWriteWait? wait = null;
        while (true)
        {
            using var admission = _runtime.Admit(_group);
            InstanceWriteResult? stopped = null;
            if (admission is not null)
            {
                var (effect, lifetime) = Until(deadline, value);
                var result = await _runtime.Writer.WriteAsync(_group, _standardKey(key), _cache, admission.State, effect, lifetime, cancellationToken).ConfigureAwait(false);
                if (!InstanceWriteWait.Stopped(result))
                {
                    return _steps.Typed(key, result, admission, wait);
                }

                stopped = result;
                admission.Dispose();
            }
            else if (!MayCatchUp())
            {
                return _steps.Unfinished(wait);
            }

            wait ??= new InstanceWriteWait(_runtime, _group, _cache, _clock);
            if (!await wait.RunsAgainAsync(stopped, admission?.State, cancellationToken).ConfigureAwait(false))
            {
                return _steps.Unfinished(wait);
            }
        }
    }
}
