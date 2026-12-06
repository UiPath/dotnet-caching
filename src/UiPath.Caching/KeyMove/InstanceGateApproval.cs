using System.Globalization;

namespace UiPath.Caching.KeyMove;

/// <summary>Short-lived evidence for one group, predecessor, move and target identity.</summary>
internal sealed record InstanceGateApproval(
    string Group, string Predecessor, string State, string Direction, int NPop, long Epoch, string Id, long? MoveId, string Claim, GenerationPair Generations, DateTimeOffset ExpiresAt, TimeProvider Clock)
{
    public Func<CancellationToken, Task<bool>>? ReadOpenClaims { get; init; }

    private StateTarget? RequestedTarget { get; init; }

    private long IssuedAt { get; } = Clock.GetTimestamp();

    private TimeSpan Lifetime { get; } = ExpiresAt - Clock.GetUtcNow();

    public static InstanceGateApproval ForTarget(string group, StateRecord prior, StateTarget target, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock) =>
        new(group, StateRecord.FormatPrev(prior.State, prior.Direction, prior.NPop, prior.Ep, prior.Id), target.State, target.Direction, target.NPop, target.Ep, target.Id, target.MoveId ?? prior.MoveId, target.Claim ?? prior.Claim, generations, expiresAt, clock) { RequestedTarget = target };

    public static InstanceGateApproval ForPending(string group, StateRecord pending, GenerationPair generations, DateTimeOffset expiresAt, TimeProvider clock) =>
        new(group, pending.Prev, pending.State, pending.Direction, pending.NPop, pending.Ep, pending.Id, pending.MoveId, pending.Claim, generations, expiresAt, clock);

    public static string? Transition(string previous, string state, string direction, int nPop)
    {
        if (previous.Split(':') is not [var prior, var priorDirection, var population, _, _])
        {
            return null;
        }

        return (prior, priorDirection, population, state, direction, nPop) switch
        {
            (KeyMoveStates.Off, "none", "0", KeyMoveStates.Preparing, "fwd", 0) => "X1",
            (KeyMoveStates.Preparing or KeyMoveStates.Switching, "fwd", "0", KeyMoveStates.Copying, "fwd", 1) => "X3",
            (KeyMoveStates.Copied, "fwd", "1", KeyMoveStates.Done, "fwd", 1) => "X5",
            _ => null,
        };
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
