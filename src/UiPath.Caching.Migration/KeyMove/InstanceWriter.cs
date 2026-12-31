using System.Collections.Concurrent;
using System.Globalization;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The writes and deletes of an instance move group in every state.</summary>
internal sealed class InstanceWriter
{
    // The steps of one write, which name its tokens. Each call has a fresh nonce, so a retried call adds new tokens; their growth is bounded by compaction.
    private const string FirstStep = ":1";
    private const string SecondStep = ":2";
    private static readonly CompositeFormat UnknownProgram = CompositeFormat.Parse("The write program {0} has no steps.");

    // The value of a write whose effect is a hash: it only tells the write from a delete.
    private static readonly RedisValue HashWritten = "h";
    private static readonly Task<InstanceWriteResult?> NotAsked = Task.FromResult<InstanceWriteResult?>(null);

    // The move id that lost its contract, by group; a state with another id is a new move and writes again.
    private readonly ConcurrentDictionary<string, string> _broken = new(StringComparer.Ordinal);

    // The moves whose broken contract was told: a late write of an earlier move breaks its group again.
    private readonly ConcurrentDictionary<(string Group, string Id), byte> _told = new();

    // The state id under which a write may have changed the first side and not the last one, by group.
    private readonly ConcurrentDictionary<string, string> _unknownLast = new(StringComparer.Ordinal);
    private readonly InstanceWitness _witness;
    private readonly InstanceSourceBreaker _breaker;
    private readonly long _fenceLife;
    private readonly Action<KeyMoveAlert>? _alert;
    private volatile bool _anyBroken;

    internal InstanceWriter(InstanceWitness witness, InstanceSourceBreaker breaker, TimeSpan fenceLife, IReplicaWait? replicaWait = null, Action<KeyMoveAlert>? alert = null)
    {
        ArgumentNullException.ThrowIfNull(witness);
        ArgumentNullException.ThrowIfNull(breaker);
        ArgumentOutOfRangeException.ThrowIfLessThan(fenceLife, TimeSpan.FromMilliseconds(1));
        _witness = witness;
        _breaker = breaker;
        _fenceLife = (long)fenceLife.TotalMilliseconds;
        ReplicaWait = replicaWait;
        _alert = alert;
    }

    // What a discarded source transaction is probed with: nothing when the step probed already, a write that a full memory does not refuse (from Redis 7.4) after deletes alone, one that it does after any store.
    private enum SourceProbe
    {
        None,
        Delete,
        Write,
    }

    /// <summary>The life of the fence a BUMP leaves, for this writer and for the mover's promotions.</summary>
    internal static TimeSpan FenceLife { get; } = TimeSpan.FromHours(1);

    /// <summary>The replica wait after each effect of a durable cache; null when none is wired.</summary>
    internal IReplicaWait? ReplicaWait { get; }

    /// <summary>Runs with the result of each write that ended without landing, for tests.</summary>
    internal Action<InstanceWriteResult>? Unwritten { get; set; }

    /// <summary>The scripts of a side, on the connection the effects and their replica wait use.</summary>
    internal MoveScripts ScriptsOf(RecordSide side) => _witness.ScriptsOf(side);

    /// <summary>The data key of a logical key on a side.</summary>
    internal RedisKey DataOf(string group, string logical, RecordSide side) => _witness.Effect(group, logical, side).Data;

    /// <summary>The first step of a write in done before the sweep, for a caller that writes the destination itself: SDEL of the source copy under the source identity. Null when it landed.</summary>
    internal async Task<InstanceWriteResult?> ClearSourceAsync(string group, string logical, StateRecord adopted, CancellationToken cancellationToken)
    {
        if (!_breaker.Admits())
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown);
        }

        var call = new WriteCall(group, logical, adopted.Id, RedisValue.Null, MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);
        return await SourceIdentityStepAsync(call, RedisValue.Null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Writes <paramref name="value"/>, or deletes the key when it is null, under the state the node has adopted.</summary>
    internal Task<InstanceWriteResult> WriteAsync(
        string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, RedisValue value, long lifetime, CancellationToken cancellationToken) =>
        WriteAsync(new WriteRequest(group, logical, cache, adopted, value, lifetime), onlyIfAbsent: false, cancellationToken);

    /// <summary>Writes the hash effect, or deletes the key when it is null, under the state the node has adopted.</summary>
    internal Task<InstanceWriteResult> WriteHashAsync(
        string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, InstanceHashEffect? effect, long lifetime, CancellationToken cancellationToken) =>
        WriteAsync(HashRequest(group, logical, cache, adopted, effect, lifetime), onlyIfAbsent: false, cancellationToken);

    /// <summary>Replaces an absent hash on the source, as <see cref="FillAsync"/> writes a value.</summary>
    internal Task<InstanceWriteResult> FillHashAsync(
        string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, InstanceHashEffect effect, long lifetime, CancellationToken cancellationToken) =>
        WriteAsync(HashRequest(group, logical, cache, adopted, effect, lifetime), onlyIfAbsent: true, cancellationToken);

    /// <summary>
    /// The hash effect (a merge), or a delete when it is null, applied only while <paramref name="guardField"/> holds exactly <paramref name="guard"/>, in one script on the copy that holds the cache.
    /// Only the one-copy states run it: off, and done after the sweep. In every state that writes two copies, or that writes the source under an identity, the write is not sent
    /// with <see cref="InstanceWriteResult.ConditionUnsupported"/>, because a condition evaluated before the first step could not be held through the second.
    /// A condition that did not hold is not sent with <see cref="InstanceWriteResult.ConditionNotMet"/> and wrote nothing.
    /// </summary>
    internal async Task<InstanceWriteResult> WriteHashIfAsync(
        string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, string guardField, RedisValue guard, InstanceHashEffect? effect, long lifetime, bool absolute, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(group);
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(adopted);

        // A token that was cancelled before the command is built stops it from being sent: that is not sent, not a throw, so the caller learns that nothing can have changed.
        if (cancellationToken.IsCancellationRequested)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.Cancelled);
        }

        if (IsBroken(group, adopted.Id))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ContractBroken);
        }

        var program = InstanceWritePrograms.Of(adopted, cache.NoOrigin, effect is null);
        if (program is not (InstanceWriteProgram.PlainSource or InstanceWriteProgram.PlainTarget))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ConditionUnsupported);
        }

        if (Admission(program, cache, adopted) is { } refused)
        {
            return refused;
        }

        var side = program == InstanceWriteProgram.PlainSource ? RecordSide.Src : RecordSide.Dst;
        var data = _witness.Effect(group, logical, side).Data;
        var scripts = _witness.ScriptsOf(side);
        var call = new WriteCall(group, logical, adopted.Id, effect is null ? RedisValue.Null : HashWritten, absolute || lifetime == MoveScripts.KeepLife ? MoveScripts.NoExpiry : lifetime, MoveScripts.NewNonce(), null, false, effect);
        try
        {
            // The command is not abandoned once sent: a cancellation could not tell a landed write from one never sent.
            bool? applied = effect is null
                ? await scripts.PlainDeleteIfAsync(data, guardField, guard).ConfigureAwait(false)
                : await scripts.PlainHashIfAsync(data, guardField, guard, effect, lifetime, absolute).ConfigureAwait(false);
            return applied switch
            {
                null => new InstanceWriteResult(InstanceWriteOutcome.NotSent, CheckedMoveResult.HashScriptsRequired),
                true => InstanceWriteResult.Applied,
                false => new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ConditionNotMet),
            };
        }
        catch (Exception ex) when (Failure(ex))
        {
            return await FailedAsync(call, ex, side, first: true, cancellationToken, ProbeOf(call.Value), conditional: true).ConfigureAwait(false);
        }
    }

    /// <summary>Writes <paramref name="value"/> on the source only while the key holds nothing; any state but forward preparing and switching is not sent, and so is a key that holds a value.</summary>
    internal Task<InstanceWriteResult> FillAsync(
        string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, RedisValue value, long lifetime, CancellationToken cancellationToken) =>
        WriteAsync(new WriteRequest(group, logical, cache, adopted, value, lifetime), onlyIfAbsent: true, cancellationToken);

    /// <summary>
    /// Stores a generated value, or the hash effect when there is one, in a two-copy state: one conditional command on the side where the state's writes put a value. The key must still be as the read before the generator saw it.
    /// It adds no token and no witness on its own side, so it retires no proof of a delete there. While the other side has a token with no witness, a failover of that side could bring its old copy back unseen, so its delete is proven first,
    /// which retires the proven tokens of that side once they are due: a key that is only filled would else grow its token set to the cap.
    /// </summary>
    internal async Task<InstanceWriteResult> FillCopiesAsync(FillTarget target, RedisValue value, InstanceHashEffect? hash, long lifetime, CancellationToken cancellationToken)
    {
        var (group, logical, cache, adopted, evidence) = target;
        if (IsBroken(group, adopted.Id))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ContractBroken);
        }

        var program = InstanceWritePrograms.Of(adopted, cache.NoOrigin, delete: false);
        if (program == InstanceWriteProgram.Closed)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.StateCloses);
        }

        if (MoveRefusal(cache, adopted) is { } refused)
        {
            return refused;
        }

        var touches = (Src: evidence.Side == RecordSide.Src || !evidence.OtherProven, Dst: evidence.Side == RecordSide.Dst || !evidence.OtherProven);
        if (touches.Src && !_breaker.Admits())
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown);
        }

        if (cache.Durable && WaitKnownToFail(touches))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable);
        }

        var call = new WriteCall(group, logical, adopted.Id, hash is null ? value : HashWritten, lifetime, MoveScripts.NewNonce(), cache.Durable ? ReplicaWait : null, Hash: hash);
        var other = Other(evidence.Side);
        if (!evidence.OtherProven && await DeleteSideAsync(call, other, cancellationToken).ConfigureAwait(false) is { Outcome: not InstanceWriteOutcome.Applied } unproven)
        {
            return unproven;
        }

        return await FillStepAsync(call, evidence, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The steps of an admitted program. A program with no steps here, <see cref="InstanceWriteProgram.Closed"/> included, throws before any command.</summary>
    internal async Task<InstanceWriteResult> RunAsync(InstanceWriteProgram program, WriteCall call, CancellationToken cancellationToken)
    {
        return program switch
        {
            InstanceWriteProgram.PlainSource => await PlainAsync(call, RecordSide.Src, waits: false, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.CheckedSource => await CheckedSourceAsync(call, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.SourceThenTarget => await TwoStepAsync(call, RecordSide.Src, RedisValue.Null, call.Value, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.MarkedTarget => await MarkedAsync(call, RecordSide.Dst, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.MarkedSource => await MarkedAsync(call, RecordSide.Src, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.SweptTarget => await SweptAsync(call, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.PlainTarget => await PlainAsync(call, RecordSide.Dst, waits: false, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.Returning => await TwoStepAsync(call, RecordSide.Dst, call.Value, RedisValue.Null, cancellationToken).ConfigureAwait(false),
            InstanceWriteProgram.TargetThenSource => await TwoStepAsync(call, RecordSide.Dst, RedisValue.Null, call.Value, cancellationToken).ConfigureAwait(false),
            _ => throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, UnknownProgram, program)),
        };
    }

    // The start gate's rule, held again at every write: a hard expiry, or a cache that must keep its data without the durable tier.
    private static bool Refused(InstanceMoveCacheRequirements cache) => cache.HardExpiry || (cache.MustKeep && !cache.Durable);

    private static SourceProbe ProbeOf(RedisValue value) => value.IsNull ? SourceProbe.Delete : SourceProbe.Write;

    private static bool Failure(Exception exception) => exception is RedisException or TimeoutException or OperationCanceledException;

    private static long Mark(WriteCall call, RecordSide side) => call.Wait?.Mark(side) ?? 0;

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    private static void CountFull(string group, bool hasRoom, RecordSide side)
    {
        if (!hasRoom)
        {
            KeyMoveTelemetry.CountCheckedBusy(group, side, CheckedMoveResult.TokenCapacity);
        }
    }

    // A hash effect travels beside a value that only says a write is not a delete.
    private static WriteRequest HashRequest(string group, string logical, InstanceMoveCacheRequirements cache, StateRecord adopted, InstanceHashEffect? effect, long lifetime)
    {
        if (effect is null)
        {
            return new WriteRequest(group, logical, cache, adopted, RedisValue.Null, MoveScripts.NoExpiry);
        }

        var life = effect.Op == InstanceHashOp.DeleteFields ? MoveScripts.NoExpiry : lifetime;
        return new WriteRequest(group, logical, cache, adopted, HashWritten, life, effect);
    }

    private static Task<bool> PlainEffectAsync(MoveScripts scripts, RedisKey data, WriteCall call)
    {
        if (call.Value.IsNull)
        {
            return scripts.PlainDeleteAsync(data);
        }

        return call.Hash is { } hash ? scripts.PlainHashAsync(data, hash, call.Lifetime) : scripts.PlainSetAsync(data, call.Value, call.Lifetime);
    }

    private async Task<InstanceWriteResult> WriteAsync(WriteRequest request, bool onlyIfAbsent, CancellationToken cancellationToken)
    {
        var (group, logical, cache, adopted, value, lifetime, hash) = request;
        ArgumentException.ThrowIfNullOrEmpty(group);
        ArgumentException.ThrowIfNullOrEmpty(logical);
        ArgumentNullException.ThrowIfNull(cache);
        ArgumentNullException.ThrowIfNull(adopted);
        if (!value.IsNull && lifetime != MoveScripts.NoExpiry)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(lifetime, 1);
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (IsBroken(group, adopted.Id))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ContractBroken);
        }

        var program = InstanceWritePrograms.Of(adopted, cache.NoOrigin, value.IsNull);
        if (onlyIfAbsent && program != InstanceWriteProgram.CheckedSource)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.StateCloses);
        }

        if (Admission(program, cache, adopted) is { } refused)
        {
            return refused;
        }

        if (cache.Durable && WaitKnownToFail(InstanceWritePrograms.WaitSides(program)))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ReplicaUnavailable);
        }

        var call = new WriteCall(group, logical, adopted.Id, value, lifetime, MoveScripts.NewNonce(), cache.Durable ? ReplicaWait : null, onlyIfAbsent, hash);
        return await RunAsync(program, call, cancellationToken).ConfigureAwait(false);
    }

    // A WAIT known to fail would hold the effect's connection for its whole timeout on every durable write, so such a write sends no effect.
    private bool WaitKnownToFail((bool Src, bool Dst) sides) =>
        ReplicaWait is { } wait && ((sides.Src && wait.KnownFailing(RecordSide.Src)) || (sides.Dst && wait.KnownFailing(RecordSide.Dst)));

    // The move's cache rules and the source breaker, before any command: a closed state, a pending state, a cache the move refuses, a no-origin cache on hold, an unhealthy source.
    private InstanceWriteResult? Admission(InstanceWriteProgram program, InstanceMoveCacheRequirements cache, StateRecord adopted)
    {
        if (program == InstanceWriteProgram.Closed)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.StateCloses);
        }

        if (program == InstanceWriteProgram.PlainSource)
        {
            return _breaker.Admits() ? null : new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown);
        }

        if (MoveRefusal(cache, adopted) is { } refused)
        {
            return refused;
        }

        return InstanceWritePrograms.TouchesSource(program) && !_breaker.Admits()
            ? new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.SourceDown)
            : null;
    }

    // What the state and the cache's traits refuse, whatever the program: a pending state, a cache the move refuses, a no-origin cache on hold, a cache whose replica wait is missing.
    private InstanceWriteResult? MoveRefusal(InstanceMoveCacheRequirements cache, StateRecord adopted)
    {
        if (!adopted.Durable)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.StatePending);
        }

        var moving = InstanceWritePrograms.Moving(adopted);
        if (moving && Refused(cache))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.UnsupportedCache);
        }

        if (moving && cache.NoOrigin && adopted.HoldAuto.Length > 0)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.NoOriginHold);
        }

        // A cache that must keep its data needs the replica wait after each effect, or a failover loses its only copy.
        return moving && cache.MustKeep && ReplicaWait is null
            ? new InstanceWriteResult(InstanceWriteOutcome.Closed, InstanceWriteResult.ReplicaWaitRequired)
            : null;
    }

    // The delete a fill proves on the side it does not fill. The tokens of the filled side stay: the fill adds no newer proof there.
    private async Task<InstanceWriteResult> DeleteSideAsync(WriteCall call, RecordSide side, CancellationToken cancellationToken)
    {
        call = call with { Taken = new TakenTokens() };
        return await RoomAsync(call, side, null, cancellationToken).ConfigureAwait(false) ??
            await FinishAsync(call, DeleteSideCoreAsync(call, side, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    private async Task<InstanceWriteResult> DeleteSideCoreAsync(WriteCall call, RecordSide side, CancellationToken cancellationToken) =>
        await StepAsync(call, side, RedisValue.Null, FirstStep, null, true, cancellationToken).ConfigureAwait(false) ?? InstanceWriteResult.Applied;

    // The conditional command of a fill. It carries no token, so nothing is proven after it; a durable cache waits for the replica as after each effect.
    private async Task<InstanceWriteResult> FillStepAsync(WriteCall call, FillEvidence evidence, CancellationToken cancellationToken)
    {
        var mark = Mark(call, evidence.Side);
        long reply;
        try
        {
            // The command is not abandoned once sent: a cancellation could not tell a landed fill from one never sent.
            cancellationToken.ThrowIfCancellationRequested();
            reply = await _witness.FillCopiesAsync(call.Group, call.Logical, evidence, call.Value, call.Hash, call.Lifetime, Bump(mark: false)).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            return await FailedAsync(call, ex, evidence.Side, first: true, cancellationToken, SourceProbe.Write, conditional: true).ConfigureAwait(false);
        }

        if (reply != MoveScripts.Written)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, reply switch
            {
                MoveScripts.ExitFenced => InstanceWriteResult.ExitFenced,
                MoveScripts.IdentityMismatch => InstanceWriteResult.IdentityChanged,
                MoveScripts.Found => InstanceWriteResult.Existed,
                MoveScripts.HashScriptsRequired => CheckedMoveResult.HashScriptsRequired,
                _ => InstanceWriteResult.ConditionNotMet,
            });
        }

        return await WaitForReplicaAsync(call, evidence.Side, mark, cancellationToken).ConfigureAwait(false)
            ? InstanceWriteResult.Applied
            : new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed);
    }

    // PSET or PDEL of a one-copy state, with no identity. Off and done after the sweep keep the cache on one server and wait for no replica.
    private async Task<InstanceWriteResult> PlainAsync(WriteCall call, RecordSide side, bool waits, CancellationToken cancellationToken)
    {
        var data = _witness.Effect(call.Group, call.Logical, side).Data;
        var scripts = _witness.ScriptsOf(side);
        var mark = Mark(call, side);
        try
        {
            // The command is not abandoned once sent: a cancellation could not tell a landed write from one never sent.
            cancellationToken.ThrowIfCancellationRequested();
            await PlainEffectAsync(scripts, data, call).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            return await FailedAsync(call, ex, side, first: true, cancellationToken, ProbeOf(call.Value)).ConfigureAwait(false);
        }

        return !waits || await WaitForReplicaAsync(call, side, mark, cancellationToken).ConfigureAwait(false)
            ? InstanceWriteResult.Applied
            : new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed);
    }

    // SSET or SDEL of the source copy under the source identity, then CHKC: a write in preparing or switching is acknowledged only after the destination record is compared.
    private async Task<InstanceWriteResult> CheckedSourceAsync(WriteCall call, CancellationToken cancellationToken)
    {
        var mark = Mark(call, RecordSide.Src);
        if (await SourceIdentityStepAsync(call, call.Value, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (!await WaitForReplicaAsync(call, RecordSide.Src, mark, cancellationToken).ConfigureAwait(false))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed);
        }

        try
        {
            return await _witness.HoldsControlAsync(call.Group, call.Logical, RecordSide.Dst, call.Id, cancellationToken).ConfigureAwait(false)
                ? InstanceWriteResult.Applied
                : new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.IdentityChanged);
        }
        catch (Exception ex) when (Failure(ex))
        {
            return await FailedAsync(call, ex, RecordSide.Dst, first: false, cancellationToken).ConfigureAwait(false);
        }
    }

    // A step with no witness: whether the replica wait of a durable cache confirmed the landed effect, true with no wait. A failure or a cancellation is no confirmation.
    private async Task<bool> WaitForReplicaAsync(WriteCall call, RecordSide side, long mark, CancellationToken cancellationToken)
    {
        if (call.Wait is not { } wait)
        {
            return true;
        }

        try
        {
            return await wait.ConfirmAsync(side, _witness.Effect(call.Group, call.Logical, side).Data, mark, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            return false;
        }
    }

    // Done before the sweep: SDEL of the source copy under the source identity, then the plain write of the destination.
    private async Task<InstanceWriteResult> SweptAsync(WriteCall call, CancellationToken cancellationToken)
    {
        var mark = Mark(call, RecordSide.Src);
        if (await SourceIdentityStepAsync(call, RedisValue.Null, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (!await WaitForReplicaAsync(call, RecordSide.Src, mark, cancellationToken).ConfigureAwait(false))
        {
            return new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ReplicaUnconfirmed);
        }

        var result = await PlainAsync(call, RecordSide.Dst, waits: true, cancellationToken).ConfigureAwait(false);
        return result.Outcome == InstanceWriteOutcome.NotSent ? result with { Outcome = InstanceWriteOutcome.Unknown } : result;
    }

    // SRCSET or SRCDEL: null when it landed, else the result that ends the write.
    private async Task<InstanceWriteResult?> SourceIdentityStepAsync(WriteCall call, RedisValue value, CancellationToken cancellationToken)
    {
        var effect = _witness.Effect(call.Group, call.Logical, RecordSide.Src);
        var scripts = _witness.ScriptsOf(RecordSide.Src);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            var step = (value.IsNull, call.HashOf(value)) switch
            {
                (true, _) => scripts.SourceDeleteAsync(effect.Data, effect.Control, call.Id),
                (_, { } hash) => scripts.SourceHashSetAsync(effect.Data, effect.Control, call.Id, hash, call.Lifetime, call.OnlyIfAbsent),
                _ => scripts.SourceSetAsync(effect.Data, effect.Control, call.Id, value, call.Lifetime, call.OnlyIfAbsent),
            };
            return await step.ConfigureAwait(false) switch
            {
                MoveScripts.IdentityMismatch => new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.IdentityChanged),
                MoveScripts.Found => new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.Existed),
                MoveScripts.HashScriptsRequired => new InstanceWriteResult(InstanceWriteOutcome.NotSent, CheckedMoveResult.HashScriptsRequired),
                _ => null,
            };
        }
        catch (Exception ex) when (Failure(ex))
        {
            return await FailedAsync(call, ex, RecordSide.Src, first: true, cancellationToken, ProbeOf(value)).ConfigureAwait(false);
        }
    }

    // The witnessed pair of a two-copy state: the first side's effect, then BUMP of the other side, which replaces its fence.
    // An exit fences the source first. A write that starts on the destination would land there and stop at the source, so both sides are asked before it.
    // Both are also asked when one of them runs no scripts, and after a write that ended unknown: nothing retires the token such a write leaves on the first side, so more of them would fill the key's token set.
    private async Task<InstanceWriteResult> TwoStepAsync(WriteCall call, RecordSide first, RedisValue firstValue, RedisValue lastValue, CancellationToken cancellationToken)
    {
        var last = Other(first);
        var unknown = _unknownLast.TryGetValue(call.Group, out var id) && string.Equals(id, call.Id, StringComparison.Ordinal);
        call = call with { Taken = new TakenTokens(), Asked = unknown || first == RecordSide.Dst || !_witness.ScriptsOf(first).UsesScripts || !_witness.ScriptsOf(last).UsesScripts };
        if (await RoomAsync(call, first, last, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (unknown)
        {
            _unknownLast.TryRemove(KeyValuePair.Create(call.Group, call.Id));
        }

        var result = await FinishAsync(call, TwoStepCoreAsync(call, first, last, firstValue, lastValue, cancellationToken), cancellationToken).ConfigureAwait(false);
        if (result.Outcome == InstanceWriteOutcome.Unknown)
        {
            _unknownLast[call.Group] = call.Id;
        }

        return result;
    }

    private async Task<InstanceWriteResult> TwoStepCoreAsync(WriteCall call, RecordSide first, RecordSide last, RedisValue firstValue, RedisValue lastValue, CancellationToken cancellationToken)
    {
        if (await StepAsync(call, first, firstValue, FirstStep, null, true, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        return await StepAsync(call, last, lastValue, SecondStep, Bump(mark: false), false, cancellationToken).ConfigureAwait(false) ?? InstanceWriteResult.Applied;
    }

    // The no-origin write: the new side first with its token as the marker, then the copy of the other side, then the marker is cleared while it is still this write's.
    // Forward the new side is the destination, in reverse the source.
    // One that stops after its first effect leaves a marker for a cleanup, so both sides are asked before it.
    private async Task<InstanceWriteResult> MarkedAsync(WriteCall call, RecordSide marked, CancellationToken cancellationToken)
    {
        call = call with { Taken = new TakenTokens(), Asked = true };
        var other = Other(marked);
        return await RoomAsync(call, marked, other, cancellationToken).ConfigureAwait(false) ??
            await FinishAsync(call, MarkedCoreAsync(call, marked, other, cancellationToken), cancellationToken).ConfigureAwait(false);
    }

    private async Task<InstanceWriteResult> MarkedCoreAsync(WriteCall call, RecordSide marked, RecordSide other, CancellationToken cancellationToken)
    {
        if (await StepAsync(call, marked, call.Value, FirstStep, Bump(mark: true), true, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (await StepAsync(call, other, RedisValue.Null, SecondStep, null, false, cancellationToken).ConfigureAwait(false) is { } unproven)
        {
            return unproven;
        }

        try
        {
            return await _witness.UnmarkWriteAsync(call.Group, call.Logical, marked, call.Id, call.Operation + FirstStep, cancellationToken).ConfigureAwait(false) switch
            {
                MoveScripts.ExitFenced => new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.ExitFenced),
                MoveScripts.IdentityMismatch => new InstanceWriteResult(InstanceWriteOutcome.Unknown, InstanceWriteResult.IdentityChanged),
                _ => InstanceWriteResult.Applied,
            };
        }
        catch (Exception ex) when (Failure(ex))
        {
            // The unmark probed the primary itself when its transaction was discarded.
            return await FailedAsync(call, ex, marked, first: false, cancellationToken, SourceProbe.None).ConfigureAwait(false);
        }
    }

    // An applied write retires the tokens it took; any other end, a thrown one included, gives them back to the proven sets.
    private async Task<InstanceWriteResult> FinishAsync(WriteCall call, Task<InstanceWriteResult> write, CancellationToken cancellationToken)
    {
        InstanceWriteResult result;
        try
        {
            result = await write.ConfigureAwait(false);
        }
        catch
        {
            await ReturnTakenAsync(call).ConfigureAwait(false);
            throw;
        }

        if (result.Outcome == InstanceWriteOutcome.Applied)
        {
            await CompactAsync(call, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await ReturnTakenAsync(call).ConfigureAwait(false);
        }

        return result;
    }

    // Each step adds a token on its side and a witness on the other, and takes the proven tokens of its side once they are due, so the write retires them after its own effects are proven.
    // The effect scripts of a write that starts on the source and sets no marker do all of it. So a side is asked before the first step only when the write says so, when a write of one step has no script to do it, or when the side comes last and its connection is down: the write then ends before it changes the first side.
    // The last side can still fill, change or go down after the first step, which then ends the write unknown.
    private Task<InstanceWriteResult?> RoomAsync(WriteCall call, RecordSide first, RecordSide? last, CancellationToken cancellationToken)
    {
        var asksFirst = call.Asked || !_witness.ScriptsOf(first).UsesScripts;
        var asksLast = last is { } side && (call.Asked || !_witness.Connected(call.Group, call.Logical, side));
        if (!asksFirst && !asksLast)
        {
            return NotAsked;
        }

        var (src, dst) = first == RecordSide.Src ? (asksFirst, asksLast) : (asksLast, asksFirst);
        return AskRoomAsync(call, src, dst, cancellationToken);
    }

    // Null when each side that is asked has room.
    private async Task<InstanceWriteResult?> AskRoomAsync(WriteCall call, bool src, bool dst, CancellationToken cancellationToken)
    {
        var source = SideRoomAsync(RecordSide.Src, src);
        var destination = SideRoomAsync(RecordSide.Dst, dst);
        try
        {
            await Task.WhenAll(source, destination).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            // Only reads and takes were sent, so nothing was applied whichever side failed. A side that answered gives its taken tokens back.
            Keep(source, destination);
            await ReturnTakenAsync(call).ConfigureAwait(false);
            var side = source.IsFaulted ? RecordSide.Src : RecordSide.Dst;
            return await FailedAsync(call, ex, side, first: true, cancellationToken).ConfigureAwait(false) with { Outcome = InstanceWriteOutcome.NotSent };
        }

        Keep(source, destination);
        var (srcRoom, dstRoom) = (await source.ConfigureAwait(false), await destination.ConfigureAwait(false));
        if (srcRoom.HasRoom && dstRoom.HasRoom)
        {
            return null;
        }

        await ReturnTakenAsync(call).ConfigureAwait(false);
        if (srcRoom.Fenced || dstRoom.Fenced)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.ExitFenced);
        }

        if (srcRoom.IdentityChanged || dstRoom.IdentityChanged)
        {
            return new InstanceWriteResult(InstanceWriteOutcome.NotSent, InstanceWriteResult.IdentityChanged);
        }

        CountFull(call.Group, srcRoom.HasRoom, RecordSide.Src);
        CountFull(call.Group, dstRoom.HasRoom, RecordSide.Dst);
        return new InstanceWriteResult(InstanceWriteOutcome.Busy, CheckedMoveResult.TokenCapacity);

        Task<WitnessRoom> SideRoomAsync(RecordSide side, bool asked) =>
            asked ? _witness.WitnessRoomAsync(call.Group, call.Logical, side, call.Id) : Task.FromResult(new WitnessRoom(true, []));

        void Keep(Task<WitnessRoom> source, Task<WitnessRoom> destination)
        {
            call.Taken?.Add(RecordSide.Src, TakenOf(source));
            call.Taken?.Add(RecordSide.Dst, TakenOf(destination));
        }

        static RedisValue[] TakenOf(Task<WitnessRoom> room) => room.IsCompletedSuccessfully ? room.Result.Proven : [];
    }

    private Task ReturnTakenAsync(WriteCall call) => call.Taken is { Any: true } taken
        ? Task.WhenAll(ReturnTakenAsync(call, RecordSide.Src, taken.Src), ReturnTakenAsync(call, RecordSide.Dst, taken.Dst))
        : Task.CompletedTask;

    // Best effort: tokens that fail to go back stay in the token sets until the cap refuses the key.
    private async Task ReturnTakenAsync(WriteCall call, RecordSide side, RedisValue[] tokens)
    {
        if (tokens.Length == 0)
        {
            return;
        }

        try
        {
            await _witness.ReturnProvenAsync(call.Group, call.Logical, side, call.Id, tokens).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            // The write has its own result already.
        }
    }

    // Per side, the peer drops its witnesses first, then the side drops its tokens: no read sees a witness whose token is gone. The write has its result already, so a side
    // that does not finish gives its tokens back, and a later write retires them.
    // A crash between the take and the retire, or an effect whose reply is lost, leaves the taken tokens in both the token set and the peer witnesses, which is safe: it only skips their compaction.
    private Task CompactAsync(WriteCall call, CancellationToken cancellationToken) => call.Taken is { Any: true } taken
        ? Task.WhenAll(CompactSideAsync(call, RecordSide.Src, taken.Src, cancellationToken), CompactSideAsync(call, RecordSide.Dst, taken.Dst, cancellationToken))
        : Task.CompletedTask;

    private async Task CompactSideAsync(WriteCall call, RecordSide side, RedisValue[] tokens, CancellationToken cancellationToken)
    {
        if (tokens.Length == 0)
        {
            return;
        }

        var retired = false;
        try
        {
            retired = await _witness.RetirePeerWitnessesAsync(call.Group, call.Logical, side, call.Id, tokens, cancellationToken).ConfigureAwait(false) &&
                await _witness.RetireTokensAsync(call.Group, call.Logical, side, call.Id, tokens, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            // Given back below.
        }

        if (!retired)
        {
            await ReturnTakenAsync(call, side, tokens).ConfigureAwait(false);
        }
    }

    // One witnessed step: null when it landed and was proven, else the result that ends the write.
    private async Task<InstanceWriteResult?> StepAsync(
        WriteCall call, RecordSide side, RedisValue value, string step, CheckedBump? bump, bool first, CancellationToken cancellationToken)
    {
        CheckedMoveResult result;
        try
        {
            var lifetime = value.IsNull ? MoveScripts.NoExpiry : call.Lifetime;
            result = await _witness.WriteStepAsync(call.Group, call.Logical, side, call.Id, value, lifetime, call.Operation + step, bump, call.Wait, call.RoomOf(first), cancellationToken, call.HashOf(value)).ConfigureAwait(false);
        }
        catch (Exception ex) when (Failure(ex))
        {
            // Only the effect can fail here with an EVAL the server refused: a failed witness or check ends as a result.
            return await FailedAsync(call, ex, side, first, cancellationToken, SourceProbe.Write, conditional: true).ConfigureAwait(false);
        }

        if (result.UnansweredSide == RecordSide.Src)
        {
            _breaker.Failed();
        }

        BreakOnContract(call, side, result);
        call.Taken?.Add(side, result.Taken);

        return result.Outcome switch
        {
            CheckedMoveOutcome.Applied or CheckedMoveOutcome.AlreadyApplied => null,
            CheckedMoveOutcome.Refused => new InstanceWriteResult(first ? InstanceWriteOutcome.NotSent : InstanceWriteOutcome.Unknown, result.ContractError ?? InstanceWriteResult.IdentityChanged),
            _ when !first => new InstanceWriteResult(InstanceWriteOutcome.Unknown, result.ContractError ?? result.BusyReason ?? result.Outcome.ToString()),
            CheckedMoveOutcome.Busy => new InstanceWriteResult(InstanceWriteOutcome.Busy, result.BusyReason),
            _ => new InstanceWriteResult(InstanceWriteOutcome.Unknown, result.ContractError),
        };
    }

    private bool IsBroken(string group, string id) =>
        _anyBroken && _broken.TryGetValue(group, out var broken) && string.Equals(broken, id, StringComparison.Ordinal);

    // Only a proof that finds its witness or token lost breaks the group; an error, a timeout or a cancellation says nothing about the contract.
    private void BreakOnContract(WriteCall call, RecordSide side, CheckedMoveResult result)
    {
        if (!result.LostContract)
        {
            return;
        }

        _broken[call.Group] = call.Id;
        _anyBroken = true;
        KeyMoveTelemetry.CountContractBroken(call.Group, side);

        // The handler is code of the application and may block, so it never runs on the write's path.
        if (_alert is { } alert && _told.TryAdd((call.Group, call.Id), 0))
        {
            var told = new KeyMoveAlert(call.Group, CheckedMove.ContractBrokenAlert, $"{StateFields.ContractHoldPrefix}{side}: {result.ContractError} This node refuses further writes of the group for this move.");
            _ = Task.Run(() => alert(told), CancellationToken.None);
        }
    }

    private CheckedBump Bump(bool mark) => new(MoveScripts.NewNonce(), _fenceLife, mark);

    // A command that was never sent leaves a first step unapplied; anything else may have landed. A source that is down, silent or unable to serve counts for the breaker, a command that never reached it included: that is how an unreachable source shows.
    // A transaction the server discarded hides its cause, so a write of nothing sent alone to the same primary tells a refusal to serve from a client error.
    private async Task<InstanceWriteResult> FailedAsync(WriteCall call, Exception exception, RecordSide side, bool first, CancellationToken cancellationToken, SourceProbe probe = SourceProbe.Delete, bool conditional = false)
    {
        await CountSourceFailureAsync(call, exception, side, probe, cancellationToken).ConfigureAwait(false);

        // A conditional write, or the effect of a step, is one script: an EVAL the server refused ran none of it, which a write of several steps cannot tell from one that landed.
        var notSent = conditional ? MoveScripts.ConditionalWriteWasNotSent(exception) : MoveScripts.CheckedWriteWasNotSent(exception);
        var outcome = first && notSent ? InstanceWriteOutcome.NotSent : InstanceWriteOutcome.Unknown;
        return new InstanceWriteResult(outcome, exception.Message);
    }

    // The witness keys are built only for a discarded transaction that is probed.
    private async Task CountSourceFailureAsync(WriteCall call, Exception exception, RecordSide side, SourceProbe probe, CancellationToken cancellationToken)
    {
        if (side != RecordSide.Src)
        {
            return;
        }

        var unanswered = InstanceSourceBreaker.LeavesSideUnanswered(exception) ||
            (probe != SourceProbe.None && MoveScripts.QueueAborted(exception) && await InstanceWitness.LeavesSideUnansweredAsync(
                exception, _witness.ScriptsOf(side), _witness.Effect(call.Group, call.Logical, side).Control, cancellationToken, memoryBound: probe == SourceProbe.Write).ConfigureAwait(false));
        if (unanswered)
        {
            _breaker.Failed();
        }
    }

    internal readonly record struct WriteCall(
        string Group, string Logical, string Id, RedisValue Value, long Lifetime, string Operation, IReplicaWait? Wait, bool OnlyIfAbsent = false, InstanceHashEffect? Hash = null, TakenTokens? Taken = null, bool Asked = false)
    {
        /// <summary>The hash effect of a step that writes <paramref name="value"/>: none for a delete.</summary>
        internal InstanceHashEffect? HashOf(RedisValue value) => value.IsNull ? null : Hash;

        internal EffectRoom RoomOf(bool first)
        {
            if (Asked)
            {
                return EffectRoom.Asked;
            }

            return first ? EffectRoom.TakeAndWitness : EffectRoom.Take;
        }
    }

    private readonly record struct WriteRequest(
        string Group, string Logical, InstanceMoveCacheRequirements Cache, StateRecord Adopted, RedisValue Value, long Lifetime, InstanceHashEffect? Hash = null);

    /// <summary>The proven tokens the steps of one write took, by side.</summary>
    internal sealed class TakenTokens
    {
        public RedisValue[] Src { get; private set; } = [];

        public RedisValue[] Dst { get; private set; } = [];

        public bool Any => Src.Length > 0 || Dst.Length > 0;

        public void Add(RecordSide side, RedisValue[]? tokens)
        {
            if (tokens is null or [])
            {
                return;
            }

            if (side == RecordSide.Src)
            {
                Src = [.. Src, .. tokens];
            }
            else
            {
                Dst = [.. Dst, .. tokens];
            }
        }
    }
}
