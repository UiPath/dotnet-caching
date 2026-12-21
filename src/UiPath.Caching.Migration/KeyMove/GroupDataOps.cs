namespace UiPath.Caching.Migration.KeyMove;

/// <summary><c>PurgeData</c> and the owned-key inventory, every delete checked by the control record of its key's slot.</summary>
internal sealed class GroupDataOps(MasterScanner scanner, IGroupKeySpace space, StateStore store, MoveScripts stateScripts, MoveScripts dataScripts, MoveKeyNames names, int batchSize = 128, int maxPasses = 5, Action<KeyMoveAlert>? alert = null, int checkEvery = 2000, IDatabase? database = null, string connectorPrefix = "") : IGroupDataOps
{
    private const int LifeBatch = 256;
    private const string UnsafeStandardKey = "standard_key_unsafe";

    public async Task<StandardInspection> InspectStandardAsync(string group, CancellationToken cancellationToken, bool forTolerance = true)
    {
        if (await store.ReadStoredAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
        {
            return new StandardInspection(0, false, false);
        }

        return await InspectAsync(group, state.Id, state.CacheIds, forTolerance, cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> PurgeStandardAsync(string group, DataGuard guard, CancellationToken cancellationToken) => PurgeAsync(group, MoveSide.Standard, guard, cancellationToken);

    public Task PurgeInPlaceAsync(string group, DataGuard guard, CancellationToken cancellationToken) => PurgeAsync(group, MoveSide.InPlace, guard, cancellationToken);

    /// <summary>The operator command: deletes the owned N keys of a group in off; it never touches records or state.</summary>
    public async Task<PurgeOutcome> PurgeDataAsync(string group, CancellationToken cancellationToken)
    {
        if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
        {
            return PurgeOutcome.NoState;
        }

        if (state is not { State: KeyMoveStates.Off, Durable: true })
        {
            return PurgeOutcome.NotApplicable;
        }

        try
        {
            // A missing record is repaired, not purged around, unless the group provably never started: no start ever stamped moveId.
            await PurgeAsync(group, MoveSide.Standard, new DataGuard(state.Id, null, AllowNoRecord: state.MoveId is null), cancellationToken).ConfigureAwait(false);
            return PurgeOutcome.Purged;
        }
        catch (PurgeRefusedException)
        {
            return PurgeOutcome.Refused;
        }
    }

    private static List<string> Managed(IReadOnlyList<string> owners, IReadOnlyList<string> cacheIds) =>
        [.. owners.Where(o => cacheIds.Contains(o, StringComparer.Ordinal))];

    private static bool WrongType(RedisType type, KeyMoveKind kind) => type != RedisType.None && KeyInventory.KindOf(type) != kind;

    // Without a connection to read with, only a start that needs no TTL may go on.
    private static string? UnsafeReason((long Ttl, RedisType Type)? live, KeyMoveKind kind, KeyMoveLeftoverSettings rules)
    {
        var needsTtl = rules.Tolerates && rules.RequireExpiry;
        return live switch
        {
            null => needsTtl ? "has no TTL that could be read" : null,
            { } read when WrongType(read.Type, kind) => WrongTypeReason(read.Type, kind),
            { } read when needsTtl && read.Ttl == -1 => "has no TTL",
            _ => null,
        };
    }

    private static string WrongTypeReason(RedisType type, KeyMoveKind kind) => $"is a {type.ToString().ToLowerInvariant()}, not the {kind.ToString().ToLowerInvariant()} its cache stores";
    private Task<StandardInspection> InspectAsync(string group, string id, IReadOnlyList<string> cacheIds, bool forTolerance, CancellationToken cancellationToken)
    {
        async Task<StandardInspection> Inspect(IAsyncEnumerable<string> keys)
        {
            // Each attempt of the scan starts a fresh walk, so the keys of an attempt the slot map voided are dropped with it.
            var walk = new StandardWalk(forTolerance);
            long walked = 0;
            await foreach (var key in keys.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (await DueAndHeldAsync(++walked, group, id, cancellationToken).ConfigureAwait(false))
                {
                    return walk.Result(true);
                }

                if (Take(group, key, cacheIds, walk) && walk.Pending.Count == LifeBatch)
                {
                    await ObserveLivesAsync(group, walk).ConfigureAwait(false);
                }
            }

            await ObserveLivesAsync(group, walk).ConfigureAwait(false);
            return walk.Result(false);
        }

        return scanner.RunAsync(space.Patterns(group, MoveSide.Standard), Inspect, cancellationToken);
    }

    // A key a managed cache owns is counted as present, and one that two caches claim, managed or not, is reported, so the standard inventory never passes over it.
    // A start that tolerates keys purges them, so a key another cache reads as one of its in-place keys, or a registered set claims, is claimed twice as well: the purge would delete that cache's live value.
    // The cache that owns the key counts too when its own in-place map gives the key back.
    private bool Take(string group, string key, IReadOnlyList<string> cacheIds, StandardWalk walk)
    {
        var inspection = space.Inspect(group, MoveSide.Standard, key);
        walk.Blocked |= ReportBlockers(group, key, inspection.Blockers, cacheIds);
        if (Managed(inspection.Owners, cacheIds).Count == 0)
        {
            return false;
        }

        IReadOnlyList<string> claimants = walk.ForTolerance ? [.. inspection.Owners, .. space.InPlaceOwnersOf(key, inspection.Owners)] : inspection.Owners;
        Report(group, key, claimants);
        walk.Take(key, claimants.Count > 1, inspection.Owners is [var owner] ? space.KindOf(group, owner) : KeyMoveKind.String);
        return true;
    }

    // A key whose TTL cannot be read counts as having none, so a connection without a database never lets a key pass as expiring.
    // A key whose Redis type is not the kind its cache stores is another cache's value, or no cache's, and blocks like a key two caches claim.
    private async Task ObserveLivesAsync(string group, StandardWalk walk)
    {
        var pending = walk.Pending;
        if (pending.Count == 0)
        {
            return;
        }

        var lives = await ReadLivesAsync(pending.Select(p => p.Key)).ConfigureAwait(false);
        for (var n = 0; n < pending.Count; n++)
        {
            walk.Tally.Observe(pending[n].Key, lives is null || lives[n].Ttl == -1);
            if (lives is not null && WrongType(lives[n].Type, pending[n].Kind))
            {
                walk.Blocked = true;
                alert?.Invoke(new KeyMoveAlert(group, UnsafeStandardKey, $"{pending[n].Key}: {WrongTypeReason(lives[n].Type, pending[n].Kind)}"));
            }
        }

        pending.Clear();
    }

    // PTTL answers -1 for a key with no expiry and -2 for one that expired since the scan, which needs no TTL; a key that is gone has no type to mismatch. Null without a database.
    private async Task<(long Ttl, RedisType Type)[]?> ReadLivesAsync(IEnumerable<string> keys)
    {
        if (database is null)
        {
            return null;
        }

        var reads = keys.Select(async key =>
        {
            var raw = (RedisKey)(connectorPrefix + key);
            var ttl = database.ExecuteAsync("PTTL", [raw], CommandFlags.DemandMaster);
            var type = database.KeyTypeAsync(raw, CommandFlags.DemandMaster);
            return ((long)await ttl.ConfigureAwait(false), await type.ConfigureAwait(false));
        }).ToArray();
        return await Task.WhenAll(reads).ConfigureAwait(false);
    }


    private async Task<bool> DueAndHeldAsync(long walked, string group, string id, CancellationToken cancellationToken) =>
        walked % checkEvery == 0 && await HeldOrMovedAsync(group, id, cancellationToken).ConfigureAwait(false);

    private async Task AddToBatchAsync(string group, List<string> batch, string key, DataGuard guard)
    {
        batch.Add(key);
        if (batch.Count == batchSize)
        {
            await DeleteBatchAsync(group, batch, guard).ConfigureAwait(false);
            batch.Clear();
        }
    }

    private async Task FlushBatchAsync(string group, List<string> batch, DataGuard guard)
    {
        if (batch.Count > 0)
        {
            await DeleteBatchAsync(group, batch, guard).ConfigureAwait(false);
        }
    }

    private async Task<bool> HeldOrMovedAsync(string group, string id, CancellationToken cancellationToken) =>
        await store.ReadStoredAsync(group, cancellationToken).ConfigureAwait(false) is not { } state || state.Id != id || state.HoldOp.Length > 0 || state.HoldAuto.Length > 0;

    private bool ReportBlockers(string group, string key, IReadOnlyList<KeyBlocker> blockers, IReadOnlyList<string> cacheIds)
    {
        var blocked = false;
        foreach (var blocker in blockers.Where(b => cacheIds.Contains(b.Cache)))
        {
            blocked = true;
            alert?.Invoke(blocker.ToAlert(group, key));
        }

        return blocked;
    }

    private async Task<bool> PurgeAsync(string group, MoveSide side, DataGuard guard, CancellationToken cancellationToken)
    {
        if (await store.ReadStoredAsync(group, cancellationToken).ConfigureAwait(false) is not { } state || state.Id != guard.Id)
        {
            throw new PurgeRefusedException($"The state of '{group}' no longer holds the identity the purge was decided under.");
        }

        await EnsureAsync(group, guard).ConfigureAwait(false);
        for (var pass = 0; pass < maxPasses; pass++)
        {
            if (await DeletePassAsync(group, side, state.CacheIds, guard, cancellationToken).ConfigureAwait(false) is not { } seen)
            {
                return false;
            }

            // N must end empty, so a master pass finding no owned key confirms it. L serves the router's per-group path again once nodes acknowledge off.
            // AcceptRefill covers data a refill can rewrite, so the first complete pass that deleted everything it saw is the last.
            if (seen == 0 || side == MoveSide.InPlace)
            {
                return true;
            }
        }

        throw new PurgeRefusedException($"Owned keys of '{group}' were still found after {maxPasses} passes on the masters.");
    }

    // A repeated attempt deletes the same keys again, which is harmless, and counts only the attempt that stood; null when it stopped on a hold.
    private Task<long?> DeletePassAsync(string group, MoveSide side, IReadOnlyList<string> cacheIds, DataGuard guard, CancellationToken cancellationToken)
    {
        async Task<long?> Pass(IAsyncEnumerable<string> keys)
        {
            var run = new PurgeRun(batchSize);
            await foreach (var key in keys.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (guard.StopWhenHeld && await DueAndHeldAsync(++run.Walked, group, guard.Id, cancellationToken).ConfigureAwait(false))
                {
                    return null;
                }

                await PurgeKeyAsync(group, side, key, cacheIds, guard, run).ConfigureAwait(false);
            }

            await VerifyPendingAsync(group, guard, run).ConfigureAwait(false);
            await FlushBatchAsync(group, run.Batch, guard).ConfigureAwait(false);
            return run.Refused is null ? run.Seen : throw new PurgeRefusedException($"The key {run.Refused}, so it was left in place and the purge cannot finish.");
        }

        return scanner.RunAsync(space.Patterns(group, side), Pass, cancellationToken);
    }

    // A key two caches own is not deleted, as which cache's data it is cannot be told. With <see cref="DataGuard.Revalidate"/> a standard key must also pass, at this moment, what the gate asked of it, whatever it passed at the start:
    // no other cache or set claims it, its Redis type is the kind its cache stores, and it has a TTL when the settings require one. A key that fails is left in place and the purge refuses.
    private async Task PurgeKeyAsync(string group, MoveSide side, string key, IReadOnlyList<string> cacheIds, DataGuard guard, PurgeRun run)
    {
        var owners = space.OwnersOf(group, side, key);
        if (Managed(owners, cacheIds).Count == 0)
        {
            return;
        }

        run.Seen++;
        if (owners.Count > 1)
        {
            Report(group, key, owners);
            run.Refused ??= $"'{key}' is owned by {string.Join(" and ", owners)}";
            return;
        }

        if (guard.Revalidate is null || side != MoveSide.Standard)
        {
            await AddToBatchAsync(group, run.Batch, key, guard).ConfigureAwait(false);
        }
        else if (space.InPlaceOwnersOf(key, owners) is { Count: > 0 } claimants)
        {
            Refuse(group, run, key, $"is also claimed as live data by {string.Join(" and ", claimants)}");
        }
        else
        {
            run.Verify.Add((key, space.KindOf(group, owners[0])));
            if (run.Verify.Count == LifeBatch)
            {
                await VerifyPendingAsync(group, guard, run).ConfigureAwait(false);
            }
        }
    }

    private async Task VerifyPendingAsync(string group, DataGuard guard, PurgeRun run)
    {
        if (run.Verify.Count == 0 || guard.Revalidate is not { } rules)
        {
            return;
        }

        var lives = await ReadLivesAsync(run.Verify.Select(v => v.Key)).ConfigureAwait(false);
        for (var n = 0; n < run.Verify.Count; n++)
        {
            var (key, kind) = run.Verify[n];
            if (UnsafeReason(lives?[n], kind, rules) is { } reason)
            {
                Refuse(group, run, key, reason);
            }
            else
            {
                await AddToBatchAsync(group, run.Batch, key, guard).ConfigureAwait(false);
            }
        }

        run.Verify.Clear();
    }

    private void Refuse(string group, PurgeRun run, string key, string reason)
    {
        alert?.Invoke(new KeyMoveAlert(group, UnsafeStandardKey, $"{key}: {reason}"));
        run.Refused ??= $"'{key}' {reason}";
    }

    private void Report(string group, string key, IReadOnlyList<string> owners)
    {
        if (owners.Count > 1)
        {
            alert?.Invoke(new KeyMoveAlert(group, "ambiguous_ownership", $"{key}: {string.Join(',', owners)}"));
        }
    }

    private async Task DeleteBatchAsync(string group, List<string> batch, DataGuard guard)
    {
        await EnsureAsync(group, guard).ConfigureAwait(false);
        var mode = guard.AllowNoRecord ? DeleteGuard.IdentityOrNoRecord : DeleteGuard.Identity;
        var deletes = batch.Select(key => dataScripts.GuardedDeleteAsync(key, names.ControlFor(group, key), mode, guard.Id)).ToArray();
        var results = await Task.WhenAll(deletes).ConfigureAwait(false);
        if (results.Any(r => r == MoveScripts.IdentityMismatch))
        {
            throw new PurgeRefusedException($"A key's control record of '{group}' holds another identity than the purge was decided under.");
        }
    }

    private async Task EnsureAsync(string group, DataGuard guard)
    {
        var held = await stateScripts.GuardAsync(names.State(group), guard.Id, guard.Fence, guard.AllowNoRecord).ConfigureAwait(false);
        if (held != MoveScripts.Written)
        {
            throw new PurgeRefusedException(held switch
            {
                MoveScripts.LeaseNotHeld => $"The lease of '{group}' is no longer held.",
                MoveScripts.GroupStarted => $"The group '{group}' has started a move, so a missing control record is not proof of an empty group.",
                _ => $"The state of '{group}' moved.",
            });
        }
    }

    private sealed class PurgeRun(int batchSize)
    {
        public long Seen { get; set; }

        public long Walked { get; set; }

        public List<string> Batch { get; } = [with(capacity: batchSize)];

        public List<(string Key, KeyMoveKind Kind)> Verify { get; } = [];

        /// <summary>The first key left in place and why; the purge refuses once its walk is done.</summary>
        public string? Refused { get; set; }
    }

    // What one walk of the owned standard keys has met. Without tolerance it only counts; with it, the keys are told apart and their TTLs read.
    private sealed class StandardWalk(bool forTolerance)
    {
        private long _counted;

        public StandardTally Tally { get; } = new();

        public List<(string Key, KeyMoveKind Kind)> Pending { get; } = [];

        public bool Blocked { get; set; }

        public bool ForTolerance => forTolerance;

        /// <summary>Notes an owned key; <paramref name="claimedTwice"/> blocks a start that tolerates keys, since the purge it needs refuses a key that two caches claim.</summary>
        public void Take(string key, bool claimedTwice, KeyMoveKind kind)
        {
            if (!forTolerance)
            {
                _counted++;
                return;
            }

            Blocked |= claimedTwice;
            if (Tally.Add(key))
            {
                Pending.Add((key, kind));
            }
        }

        public StandardInspection Result(bool stopped) =>
            forTolerance ? Tally.Result(Blocked, stopped) : new StandardInspection(_counted, Blocked, stopped);
    }
}