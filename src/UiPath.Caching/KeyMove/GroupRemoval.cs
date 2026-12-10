using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary><c>RemoveGroup</c>, the one command that deletes control records and the state, for a off group or a done group whose sweep completed.</summary>
/// <remarks>The claim field goes first, the records next and the state last, so a command that stopped half way is repeated from the state it left.</remarks>
/// <param name="dropClaim">CLAIMDROP of the move claim, which another change owns; null when the group takes no claim.</param>
/// <param name="sets">What a done group with a set cache must show before it goes; null checks nothing.</param>
internal sealed class GroupRemoval(
    StateStore store,
    MoveScripts stateScripts,
    MoveScripts controlScripts,
    MoveKeyNames names,
    Func<string, LeaseFence?, CancellationToken, Task<ClaimOutcome>>? dropClaim = null,
    SetCacheCheck? sets = null)
{
    private const string SetsOnOldKeys = "remove_sets_on_old_keys";
    private const string ThisNode = "this node";
    private const string NoAdverts = "no node advertises";
    private const int Batch = 512;

    public async Task<RemoveOutcome> RemoveGroupAsync(string group, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
        {
            return RemoveOutcome.NoState;
        }

        // An Off group whose destination sweep is pending still has keys a reverse exit left behind.
        var terminal = state.State == KeyMoveStates.Off
            ? state.Field(StateFields.ColdStart).Length == 0 && state.Field(StateFields.DestinationSweepPending) != state.Id
            : state.State == KeyMoveStates.Done && state.Swept == state.Id;
        if (!state.Durable || !terminal)
        {
            return RemoveOutcome.NotApplicable;
        }

        // Without the group a node plans plain, and a set has no origin to refill from: its members on the new side would be stranded.
        if (state.State == KeyMoveStates.Done && await OldKeyHoldersAsync(group, cancellationToken).ConfigureAwait(false) is { } holders)
        {
            sets?.Alert?.Invoke(new KeyMoveAlert(group, SetsOnOldKeys, holders));
            return RemoveOutcome.SetCachesOnOldKeys;
        }

        // Nothing is touched under a lease that is gone or a state that moved since it was read.
        if (await stateScripts.GuardAsync(names.State(group), state.Id, fence).ConfigureAwait(false) != MoveScripts.Written)
        {
            return RemoveOutcome.Refused;
        }

        if (await DropHeldClaimAsync(group, state, fence, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        if (await DeleteRecordsAsync(group, state.Ep).ConfigureAwait(false) > 0)
        {
            return RemoveOutcome.RecordsRemain;
        }

        var key = names.State(group);
        return await stateScripts.GuardedDeleteAsync(key, key, DeleteGuard.Identity, state.Id, fence).ConfigureAwait(false) switch
        {
            MoveScripts.IdentityMismatch or MoveScripts.LeaseNotHeld => RemoveOutcome.Refused,
            _ => RemoveOutcome.Removed,
        };
    }

    // A node that lists no cache of the group may still run an older build that keys the set on the old side, so only a cache list without it clears the node.
    private static bool KeysOldSide(NodeAdvert advert, string group, string set) =>
        !advert.NewSideSetsOf(group).Contains(set, StringComparer.Ordinal) && advert.CachesOf(group)?.Contains(set, StringComparer.Ordinal) != false;

    // The nodes that may still key a set cache of the group on the old side, a stale node included; null when none may.
    private async Task<string?> OldKeyHoldersAsync(string group, CancellationToken cancellationToken)
    {
        if (sets is null || sets.OnInstances?.Invoke(group) == true)
        {
            return null;
        }

        var setCaches = sets.Caches.Where(c => c.Group == group && c.Kind == KeyMoveKind.Set).ToArray();
        if (setCaches.Length == 0)
        {
            return null;
        }

        if (setCaches.Any(c => !c.KeysOnNewSide))
        {
            return ThisNode;
        }

        if (sets.Fleet is null || await sets.Fleet(cancellationToken).ConfigureAwait(false) is not { } adverts)
        {
            return null;
        }

        if (adverts.Count == 0)
        {
            return NoAdverts;
        }

        var holders = string.Join(',', adverts.Where(a => a.Age > sets.AdvertFresh || setCaches.Any(c => KeysOldSide(a, group, c.Name))).Select(a => a.Node));
        return holders.Length == 0 ? null : holders;
    }

    private async Task<RemoveOutcome?> DropHeldClaimAsync(string group, StateRecord state, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (state.Claim.Length > 0)
        {
            if (dropClaim is null)
            {
                return RemoveOutcome.ClaimHeld;
            }

            if (await dropClaim(group, fence, cancellationToken).ConfigureAwait(false) != ClaimOutcome.Done)
            {
                return RemoveOutcome.ClaimDropFailed;
            }
        }

        return null;
    }

    private async Task<int> DeleteRecordsAsync(string group, long ep)
    {
        var remaining = 0;
        foreach (var chunk in names.SlotSet().Chunk(Batch))
        {
            var deletes = await Task.WhenAll(chunk.Select(slot => DeleteRecordAsync(group, slot, ep))).ConfigureAwait(false);
            remaining += deletes.Count(d => d == MoveScripts.IdentityMismatch);
        }

        return remaining;
    }

    private Task<long> DeleteRecordAsync(string group, int slot, long ep)
    {
        var record = names.Control(group, slot);
        return controlScripts.GuardedDeleteAsync(record, record, DeleteGuard.EpochAtMost, ep.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }
}
