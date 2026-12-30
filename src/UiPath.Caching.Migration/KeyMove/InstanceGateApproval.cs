using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Short-lived evidence for one group, predecessor, move and target identity.</summary>
internal sealed record InstanceGateApproval(
    string Group, string Predecessor, string State, string Direction, int NPop, long Epoch, string Id, long? MoveId, string Claim, GenerationPair Generations, DateTimeOffset ExpiresAt, TimeProvider Clock, TimeSpan ClockRegressionBound)
{
    public Func<CancellationToken, Task<bool>>? ReadOpenClaims { get; init; }

    /// <summary>The replica modes a start stores before its first write; null for any other transition.</summary>
    public (ReplicaModeChange Source, ReplicaModeChange Destination)? Replicas { get; init; }

    private HashEntry[]? CloseFields { get; init; }

    private StateTarget? RequestedTarget { get; init; }

    /// <summary>The record of the allowed keys the evidence was read under and its checksum, which is fixed for the move's life; a state write is refused unless the record still holds it. Null where no record is kept.</summary>
    private (RedisKey Key, string Sum)? AllowedRecord { get; init; }

    private long IssuedAt { get; } = Clock.GetTimestamp();

    private TimeSpan Lifetime { get; } = ExpiresAt - Clock.GetUtcNow();

    public static InstanceGateApproval ForTarget(string group, StateRecord prior, StateTarget target, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock, TimeSpan clockRegressionBound, (RedisKey Key, string Sum)? allowed = null) =>
        new(group, StateRecord.FormatPrev(prior.State, prior.Direction, prior.NPop, prior.Ep, prior.Id), target.State, target.Direction, target.NPop, target.Ep, target.Id, target.MoveId ?? prior.MoveId, target.Claim ?? prior.Claim, generations, expiresAt, clock, clockRegressionBound)
        {
            RequestedTarget = target,
            CloseFields = target.State == KeyMoveStates.Done ? InstanceGateWrite.ReadCloseFields(prior) : null,
            AllowedRecord = allowed,
        };

    public static InstanceGateApproval ForPending(string group, StateRecord pending, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock, TimeSpan clockRegressionBound, (RedisKey Key, string Sum)? allowed = null) =>
        new(group, pending.Prev, pending.State, pending.Direction, pending.NPop, pending.Ep, pending.Id, pending.MoveId, pending.Claim, generations, expiresAt, clock, clockRegressionBound)
        {
            CloseFields = pending.State == KeyMoveStates.Done ? InstanceGateWrite.ReadCloseFields(pending) : null,
            AllowedRecord = allowed,
        };

    public static string? Transition(string previous, string state, string direction, int nPop)
    {
        var (name, validShape) = ClassifyTransition(previous, state, direction, nPop);
        return validShape ? name : null;
    }

    public static (string? Name, bool ValidShape) ClassifyTransition(string previous, string state, string direction, int nPop)
    {
        if (previous.Split(':') is not [var prior, var priorDirection, var population, _, _])
        {
            return default;
        }

        (string Name, string PriorDirection, string PriorPopulation, int TargetPopulation)? transition = (prior, state) switch
        {
            // The reverse copy uses the same stage pair as forward copy from Preparing.
            (KeyMoveStates.Preparing or KeyMoveStates.Switching, KeyMoveStates.Copying) when priorDirection == "rev" && direction == "rev" => null,
            (KeyMoveStates.Off, KeyMoveStates.Preparing) => ("X1", "none", "0", 0),
            (KeyMoveStates.Preparing, KeyMoveStates.Switching) => ("X2", "fwd", "0", 0),
            (KeyMoveStates.Switching, KeyMoveStates.Copying) => ("X3", "fwd", "0", 1),
            (KeyMoveStates.Preparing, KeyMoveStates.Copying) => ("X3o", "fwd", "0", 1),
            (KeyMoveStates.Copied, KeyMoveStates.Done) => ("X5", "fwd", "1", 1),
            _ => null,
        };

        return transition is { } gate
            ? (gate.Name, priorDirection == gate.PriorDirection && direction == "fwd" && population == gate.PriorPopulation && nPop == gate.TargetPopulation)
            : default;
    }

    public static bool PreviousEpochMatches(StateRecord pending, StateRecord prior) =>
        prior.Ep == pending.Ep - 1 || (prior.Ep == pending.Ep - 2 && InstanceWitness.IsJoinedGatedEntryRepair(pending));

    public static StateRecord? PreviousState(StateRecord pending)
    {
        if (pending.Prev.Split(':') is not [var stage, var direction, var population, var epoch, var id] ||
            !long.TryParse(epoch, NumberStyles.None, CultureInfo.InvariantCulture, out var fromEpoch) || fromEpoch >= pending.Ep || id.Length == 0)
        {
            return null;
        }

        return stage is KeyMoveStates.Off or KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done &&
            direction is "none" or "fwd" or "rev" && population is "0" or "1"
            ? pending with { State = stage, Direction = direction, NPop = population[0] - '0', Ep = fromEpoch, Id = id, Durable = true }
            : null;
    }

    /// <summary>The same evidence for the approved target once it also records what the evidence judged.</summary>
    public InstanceGateApproval Carrying(StateTarget target) => this with { RequestedTarget = target };

    public TimeSpan Remaining()
    {
        var wall = ExpiresAt - Clock.GetUtcNow();
        var monotonic = Lifetime - Clock.GetElapsedTime(IssuedAt);
        return wall < monotonic ? wall : monotonic;
    }

    /// <summary>Whether a write could still use the approval after the reserve passes; <see cref="ForWrite"/> refuses once only that and the clock regression bound is left.</summary>
    public bool Outlasts(TimeSpan reserve) => ClockRegressionBound >= TimeSpan.Zero && Remaining() > ClockRegressionBound + reserve;

    /// <summary>The bounds of a write at <paramref name="redisTime"/>; null once no more than the clock regression bound and <paramref name="reserve"/> is left.</summary>
    public InstanceGateWrite? ForWrite(DateTimeOffset redisTime, TimeSpan reserve = default)
    {
        // The Redis sample predates receipt, so adding the remaining lifetime at receipt is conservative.
        var remaining = Remaining();
        if (ClockRegressionBound < TimeSpan.Zero || remaining <= ClockRegressionBound + reserve)
        {
            return null;
        }

        // Redis TIME and absolute expiry are wall-clock based. Charge the worst allowed elapsed-time
        // shortfall through execution, even if the leader and Redis wall clocks move together.
        // Redis expiration can still see the key in the deadline millisecond itself.
        var deadline = (redisTime + (remaining - ClockRegressionBound)).ToUnixTimeMilliseconds() - 1;
        return deadline > 0 ? new InstanceGateWrite(deadline, CloseFields, AllowedRecord) : null;
    }

    public bool Matches(string group, StateExpectation expected, StateTarget target)
    {
        if (group != Group || expected is not { Durable: 1, Abandon: false } || target != RequestedTarget || target.Prev != Predecessor)
        {
            return false;
        }

        return Predecessor.Split(':') is [_, _, _, var epoch, var id] &&
            epoch == expected.Ep?.ToString(System.Globalization.CultureInfo.InvariantCulture) && id == expected.Id;
    }

    public bool Matches(string group, StateRecord pending) =>
        group == Group && pending.Prev == Predecessor && pending.State == State && pending.Direction == Direction &&
        pending.NPop == NPop && pending.Ep == Epoch && pending.Id == Id && pending.MoveId == MoveId && pending.Claim == Claim;
}
