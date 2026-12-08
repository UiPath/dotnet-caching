using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The path client of a cache in an instance move group: reads and writes go where the adopted state puts them, and each operation is admitted through the epoch gate.</summary>
internal sealed class InstanceMoveClient<T> : IPathClient<T>, IOriginCap
    where T : class
{
    private const string SharedConnection = "The instance move runtime sends the reads and the effects of the {0} instance on one connection, so a read would queue behind the replica wait of an effect: give each its own multiplexer.";

    private static readonly RecordSide[] Sides = [RecordSide.Src, RecordSide.Dst];

    private readonly string _group;
    private readonly InstanceMoveCacheRequirements _cache;
    private readonly Func<string, string> _standardKey;
    private readonly IKeyMoveCodec<T> _codec;
    private readonly IInstanceMoveRuntime _runtime;
    private readonly TimeProvider _clock;
    private readonly Func<TimeSpan> _settleWithin;
    private readonly Action<string, TimeSpan, AdmittedUnit>? _holdAdmission;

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
        _clock = clock;
        _settleWithin = settleWithin;
        _holdAdmission = holdAdmission;
    }

    public TimeSpan? SettleWithin => _settleWithin();

    public bool Moving => _runtime.State(_group) is { } state && InstanceWritePrograms.Moving(state);

    public bool NoFallback => Moving;

    public bool KeepsStoredOnFill => true;

    internal InstanceMoveCacheRequirements Requirements => _cache;

    public async ValueTask<PathRead<T>> ReadAsync(string key, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        try
        {
            var bytes = await ReadBytesAsync(_standardKey(key), admission.State, cancellationToken).ConfigureAwait(false);
            return bytes is { } read ? Interpret(read) : PathRead<T>.Of(ReadOutcome.Unavailable);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }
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

    public void ExitOrigin() => _runtime.Breaker.ExitOrigin();

    public ValueTask<WriteResult> SetAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (deadline is { } at && at <= _clock.GetUtcNow())
        {
            return RemoveAsync(key, cancellationToken);
        }

        return WriteAsync(key, _codec.Encode(value), deadline, fill: false, cancellationToken);
    }

    public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
        WriteAsync(key, RedisValue.Null, null, fill: false, cancellationToken);

    // A conditional create is not sent: it may not write over a value or delete one.
    public ValueTask<AddResult> TryCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
        ValueTask.FromResult<AddResult>(AddOutcome.NotSent);

    // A fill is a source write that leaves a value in place. Where both copies are live, or the cache lives on one side, it is not sent.
    public ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken) =>
        FillsOnSource(_runtime.State(_group)) ? WriteAsync(key, _codec.Encode(value), deadline, fill: true, cancellationToken) : ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent);

    private static void RequireOwnConnections(IInstanceMoveRuntime runtime)
    {
        var shared = Sides.Where(side => ReferenceEquals(runtime.Witness.ConnectionOf(side), runtime.Writer.ScriptsOf(side).Multiplexer)).Cast<RecordSide?>().FirstOrDefault();
        if (shared is { } sharedSide)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, SharedConnection, sharedSide));
        }
    }

    private static bool FillsOnSource(StateRecord? state) =>
        state is { Direction: not MoverPasses.Reverse, State: KeyMoveStates.Preparing or KeyMoveStates.Switching };

    // The source is read in every state but a forward done, where the cache lives on the destination.
    private static bool ReadsSource(StateRecord? state) => state is not null && !(state.State == KeyMoveStates.Done && state.Direction != MoverPasses.Reverse);

    private static bool ReadsBothCopies(StateRecord state) =>
        state.State != KeyMoveStates.Off && (state.Direction == MoverPasses.Reverse || state.State is KeyMoveStates.Copying or KeyMoveStates.Copied);

    // Null when the read cannot be answered: a state that is not durable, a side that did not answer, or a source the breaker does not admit for a cache with no origin.
    private Task<RedisValue?> ReadBytesAsync(string logical, StateRecord state, CancellationToken cancellationToken)
    {
        if (!ReadsSource(state))
        {
            return ReadPlainAsync(RecordSide.Dst, logical, null);
        }

        return ReadsBothCopies(state) ? ReadBothAsync(logical, state, cancellationToken) : ReadPlainAsync(RecordSide.Src, logical, _runtime.Breaker);
    }

    private async Task<RedisValue?> ReadBothAsync(string logical, StateRecord state, CancellationToken cancellationToken)
    {
        if (!state.Durable)
        {
            return null;
        }

        if (!_runtime.Breaker.Admits())
        {
            return SourceDownRead();
        }

        var failures = new WitnessReadFailures();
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

    private async ValueTask<WriteResult> WriteAsync(string key, RedisValue value, DateTimeOffset? deadline, bool fill, CancellationToken cancellationToken)
    {
        using var admission = _runtime.Admit(_group);
        if (admission is null)
        {
            return WriteOutcome.NotSent;
        }

        var lifetime = MoveScripts.NoExpiry;
        if (deadline is { } at)
        {
            var left = (long)Math.Ceiling((at - _clock.GetUtcNow()).TotalMilliseconds);
            if (left <= 0 && fill)
            {
                return WriteOutcome.NotSent;
            }

            if (left <= 0)
            {
                value = RedisValue.Null;
            }
            else
            {
                lifetime = left;
            }
        }

        var writer = _runtime.Writer;
        var result = await (fill
            ? writer.FillAsync(_group, _standardKey(key), _cache, admission.State, value, lifetime, cancellationToken)
            : writer.WriteAsync(_group, _standardKey(key), _cache, admission.State, value, lifetime, cancellationToken)).ConfigureAwait(false);
        return Typed(key, result, admission);
    }

    private WriteResult Typed(string key, InstanceWriteResult result, InstanceAdmission admission)
    {
        switch (result.Outcome)
        {
            case InstanceWriteOutcome.Applied:
                return WriteOutcome.Committed;
            case InstanceWriteOutcome.Unknown:
                HoldAdmission(key, admission);
                return WriteResult.UnknownWithin(_settleWithin());
            default:
                return WriteOutcome.NotSent;
        }
    }

    // A command with no identity may land after the node acknowledges the next one, so its unit stays counted for as long as the command can stay in flight.
    private void HoldAdmission(string key, InstanceAdmission admission)
    {
        if (admission.Detach() is not { } unit)
        {
            return;
        }

        var window = _settleWithin();
        if (_holdAdmission is { } hold)
        {
            hold(key, window, unit);
        }
        else
        {
            PendingMutations.ReleaseAdmissionAsync(unit, _clock, _clock.After(window)).Forget();
        }
    }
}
