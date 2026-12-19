using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Short-lived evidence for one group, predecessor, move and target identity.</summary>
internal sealed record InstanceGateApproval(
    string Group, string Predecessor, string State, string Direction, int NPop, long Epoch, string Id, long? MoveId, string Claim, GenerationPair Generations, DateTimeOffset ExpiresAt, TimeProvider Clock, TimeSpan ClockRegressionBound)
{
    public Func<CancellationToken, Task<bool>>? ReadOpenClaims { get; init; }

    private HashEntry[]? CloseFields { get; init; }

    private StateTarget? RequestedTarget { get; init; }

    /// <summary>The stored allowed keys the evidence was read under, as the state holds them (empty for none); null for the start, which stores them itself. A write is refused once either differs.</summary>
    private (string Source, string Destination)? AllowedKeys { get; init; }

    private long IssuedAt { get; } = Clock.GetTimestamp();

    private TimeSpan Lifetime { get; } = ExpiresAt - Clock.GetUtcNow();

    public static InstanceGateApproval ForTarget(string group, StateRecord prior, StateTarget target, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock, TimeSpan clockRegressionBound) =>
        new(group, StateRecord.FormatPrev(prior.State, prior.Direction, prior.NPop, prior.Ep, prior.Id), target.State, target.Direction, target.NPop, target.Ep, target.Id, target.MoveId ?? prior.MoveId, target.Claim ?? prior.Claim, generations, expiresAt, clock, clockRegressionBound)
        {
            RequestedTarget = target,
            CloseFields = target.State == KeyMoveStates.Done ? InstanceGateWrite.ReadCloseFields(prior) : null,
            // The start that writes the sets is the one write with nothing stored to guard; a pending start already holds them.
            AllowedKeys = ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop).Name == "X1" ? null : StoredAllowedKeys(prior),
        };

    public static InstanceGateApproval ForPending(string group, StateRecord pending, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock, TimeSpan clockRegressionBound) =>
        new(group, pending.Prev, pending.State, pending.Direction, pending.NPop, pending.Ep, pending.Id, pending.MoveId, pending.Claim, generations, expiresAt, clock, clockRegressionBound)
        {
            CloseFields = pending.State == KeyMoveStates.Done ? InstanceGateWrite.ReadCloseFields(pending) : null,
            AllowedKeys = StoredAllowedKeys(pending),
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

    public TimeSpan Remaining()
    {
        var wall = ExpiresAt - Clock.GetUtcNow();
        var monotonic = Lifetime - Clock.GetElapsedTime(IssuedAt);
        return wall < monotonic ? wall : monotonic;
    }

    /// <summary>Whether a write could still use the approval after the reserve passes; <see cref="ForWrite"/> refuses once only the clock regression bound is left.</summary>
    public bool Outlasts(TimeSpan reserve) => ClockRegressionBound >= TimeSpan.Zero && Remaining() > ClockRegressionBound + reserve;

    public InstanceGateWrite? ForWrite(DateTimeOffset redisTime)
    {
        // The Redis sample predates receipt, so adding the remaining lifetime at receipt is conservative.
        var remaining = Remaining();
        if (ClockRegressionBound < TimeSpan.Zero || remaining <= ClockRegressionBound)
        {
            return null;
        }

        // Redis TIME and absolute expiry are wall-clock based. Charge the worst allowed elapsed-time
        // shortfall through execution, even if the leader and Redis wall clocks move together.
        // Redis expiration can still see the key in the deadline millisecond itself.
        var deadline = (redisTime + (remaining - ClockRegressionBound)).ToUnixTimeMilliseconds() - 1;
        return deadline > 0 ? new InstanceGateWrite(deadline, CloseFields, AllowedKeys) : null;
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
        pending.NPop == NPop && pending.Ep == Epoch && pending.Id == Id && pending.MoveId == MoveId && pending.Claim == Claim &&
        (AllowedKeys is not { } keys || (pending.Field(StateFields.AllowedKeysSource) == keys.Source && pending.Field(StateFields.AllowedKeysDestination) == keys.Destination));

    // A gate that approves a step past the start has read both sets (an unreadable set refuses it), so a state with none to guard is one no gate reads.
    // A set stored with no keys ("v1:") is present and guarded; only a field that is absent skips the guard.
    private static (string Source, string Destination)? StoredAllowedKeys(StateRecord state) =>
        state.Field(StateFields.AllowedKeysSource) is { Length: > 0 } source && state.Field(StateFields.AllowedKeysDestination) is { Length: > 0 } destination
            ? (source, destination)
            : null;
}
