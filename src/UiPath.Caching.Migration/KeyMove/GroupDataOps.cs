namespace UiPath.Caching.Migration.KeyMove;

/// <summary><c>PurgeData</c> and the owned-key inventory, every delete checked by the control record of its key's slot.</summary>
internal sealed class GroupDataOps(MasterScanner scanner, IGroupKeySpace space, StateStore store, MoveScripts stateScripts, MoveScripts dataScripts, MoveKeyNames names, int batchSize = 128, int maxPasses = 5, Action<KeyMoveAlert>? alert = null, int checkEvery = 2000, IDatabase? database = null, string connectorPrefix = "", PurgeLedger? ledger = null) : IGroupDataOps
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
            throw new PurgeRefusedException(PurgeRefusal.StateMoved, $"The state of '{group}' no longer holds the identity the purge was decided under.");
        }

        await EnsureAsync(group, guard).ConfigureAwait(false);
        var budget = side == MoveSide.Standard && guard.Revalidate is { MaxKeys: { } accepted } ? new PurgeBudget(accepted, PurgeRules.Spent(state), PurgeMark.Of(state)) : null;
        for (var pass = 0; pass < maxPasses; pass++)
        {
            var counted = budget is null
                ? await DeletePassAsync(group, side, state.CacheIds, guard, cancellationToken).ConfigureAwait(false)
                : await CountedPassAsync(group, state.CacheIds, guard, budget, cancellationToken).ConfigureAwait(false);
            if (counted is not { } seen)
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

        throw new PurgeRefusedException(PurgeRefusal.KeysRemain, $"Owned keys of '{group}' were still found after {maxPasses} passes on the masters.");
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

                if (Judge(group, side, key, cacheIds, guard, run) is { } check)
                {
                    run.Batch.Add((key, check.Asked));
                    await FlushAsync(group, guard, run, walkDone: false).ConfigureAwait(false);
                }
            }

            await FlushAsync(group, guard, run, walkDone: true).ConfigureAwait(false);
            return run.Seen();
        }

        return scanner.RunAsync(space.Patterns(group, side), Pass, cancellationToken);
    }

    // Deletes the batch once it is full, and what is left of it when the walk is done.
    private async Task FlushAsync(string group, DataGuard guard, PurgeRun run, bool walkDone)
    {
        if (run.Batch.Count == 0 || (!walkDone && run.Batch.Count < batchSize))
        {
            return;
        }

        await DeleteBatchAsync(group, run.Batch, guard, run).ConfigureAwait(false);
        run.Batch.Clear();
    }

    // The purge of a start that accepted keys deletes no more of them, in all its runs, than the start counted. The walk deletes nothing: it finds the distinct keys the purge would delete, and more of them than are left of the count
    // refuse the purge as it stands. The keys are then reserved in the state, and the reservation proved on a replica, before any is deleted: a leader that fails in between has counted them,
    // and so has the replica that takes over from the master of the state. What the server left is given back.
    private async Task<long?> CountedPassAsync(string group, IReadOnlyList<string> cacheIds, DataGuard guard, PurgeBudget budget, CancellationToken cancellationToken)
    {
        async Task<Survey?> Walk(IAsyncEnumerable<string> keys)
        {
            // Each attempt of the scan starts a fresh survey, so the keys of an attempt the slot map voided are dropped with it.
            var survey = new Survey(new PurgeRun(batchSize));
            await foreach (var key in keys.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (guard.StopWhenHeld && await DueAndHeldAsync(++survey.Run.Walked, group, guard.Id, cancellationToken).ConfigureAwait(false))
                {
                    return null;
                }

                if (Exceeds(survey, budget, group, key, cacheIds, guard))
                {
                    return survey;
                }
            }

            return survey;
        }

        if (await scanner.RunAsync(space.Patterns(group, MoveSide.Standard), Walk, cancellationToken).ConfigureAwait(false) is not { } found)
        {
            return null;
        }

        if (found.Found.Count > budget.Left)
        {
            var reason = $"more than {budget.Left} standard keys are there to purge: the start accepted {budget.Accepted} and its purges have counted {budget.Spent}";
            alert?.Invoke(new KeyMoveAlert(group, UnsafeStandardKey, reason));
            throw new PurgeRefusedException(PurgeRefusal.OverCount, $"Nothing was deleted, as {reason}.");
        }

        if (found.Found.Count > 0 && !await DeleteCountedAsync(group, cacheIds, found, guard, budget, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return found.Run.Seen();
    }

    // False when it stopped on a hold. A hold is looked for before every batch: the walk only looks every so many keys, and the deletes of a long list would go on under a hold set since.
    // The keys that were reserved and not deleted, by a stop or by the server, are given back to the count.
    private async Task<bool> DeleteCountedAsync(string group, IReadOnlyList<string> cacheIds, Survey survey, DataGuard guard, PurgeBudget budget, CancellationToken cancellationToken)
    {
        var before = budget.Spent;
        var book = await ReserveAsync(group, guard, budget, before + survey.Found.Count, cancellationToken).ConfigureAwait(false);
        long deleted = 0;
        var held = false;
        var recheck = new PurgeRun(batchSize);
        foreach (var chunk in survey.Found.Chunk(batchSize))
        {
            held = guard.StopWhenHeld && await HeldOrMovedAsync(group, guard.Id, cancellationToken).ConfigureAwait(false);
            if (held)
            {
                break;
            }

            deleted += await DeleteBatchAsync(group, Rejudged(group, chunk, cacheIds, guard, recheck), guard, survey.Run).ConfigureAwait(false);
        }

        survey.Run.Refused ??= recheck.Refused;
        if (deleted < survey.Found.Count)
        {
            if (!await book.ReleaseAsync(group, guard, budget.Mark.Reserve, before + deleted, cancellationToken).ConfigureAwait(false))
            {
                throw new PurgeRefusedException(PurgeRefusal.CountNotStored, $"The count of the keys purged in '{group}' could not be stored.");
            }

            budget.Settle(before + deleted);
        }

        return !held;
    }

    // The name is judged again here, next to its delete: the walk may have taken long, and what a key is by its name can have changed with the versions the node knows.
    private List<(string Key, KeyCheck? Check)> Rejudged(string group, string[] chunk, IReadOnlyList<string> cacheIds, DataGuard guard, PurgeRun recheck)
    {
        var batch = new List<(string Key, KeyCheck? Check)>(chunk.Length);
        foreach (var key in chunk)
        {
            if (Judge(group, MoveSide.Standard, key, cacheIds, guard, recheck) is { } check)
            {
                batch.Add((key, check.Asked));
            }
        }

        return batch;
    }

    // No key is deleted before every replica of the state's master holds the count that includes it. The count is written only while the state still holds what this purge read, so a purge that another one has overtaken writes nothing.
    // A reservation that was not proved may still be on the master, and nothing was deleted under it, so the count from before is written back: a purge that keeps failing here must not use up what the start accepted.
    // That write names the reservation, so it changes nothing when the reservation never reached the state, or when another purge has reserved since. When it fails the count stays too high, which only makes the purge refuse.
    private async Task<PurgeLedger> ReserveAsync(string group, DataGuard guard, PurgeBudget budget, long spent, CancellationToken cancellationToken)
    {
        if (ledger is null)
        {
            throw new PurgeRefusedException(PurgeRefusal.CountNotConfirmed, $"The count of the keys to purge in '{group}' has nowhere to be confirmed, so no key is deleted.");
        }

        var next = new PurgeMark(PurgeMark.Text(spent), MoveScripts.NewNonce());
        if (await ledger.ReserveAsync(group, guard, budget.Mark, next, cancellationToken).ConfigureAwait(false))
        {
            budget.Reserve(spent, next);
            return ledger;
        }

        await ledger.ReleaseAsync(group, guard, next.Reserve, budget.Spent, cancellationToken).ConfigureAwait(false);
        throw new PurgeRefusedException(PurgeRefusal.CountNotConfirmed, $"The count of the keys to purge in '{group}' was not confirmed on every replica of the state, so no key is deleted.");
    }

    // True once the walk has found more keys to delete than are left of the count; a key met twice is judged and counted once.
    private bool Exceeds(Survey survey, PurgeBudget budget, string group, string key, IReadOnlyList<string> cacheIds, DataGuard guard) =>
        !survey.Found.Contains(key) && Judge(group, MoveSide.Standard, key, cacheIds, guard, survey.Run) is not null && survey.Found.Add(key) && survey.Found.Count > budget.Left;

    // Whether the purge may delete the key by its name, with what the server must still find when it deletes; null when the key is not the group's or is left in place.
    // A key two caches own is not deleted, as which cache's data it is cannot be told. With <see cref="DataGuard.Revalidate"/> a standard key that another cache or a set claims as live data is left as well, and the purge refuses.
    private Checked? Judge(string group, MoveSide side, string key, IReadOnlyList<string> cacheIds, DataGuard guard, PurgeRun run)
    {
        var owners = space.OwnersOf(group, side, key);
        if (Managed(owners, cacheIds).Count == 0)
        {
            return null;
        }

        run.Owned++;
        if (owners.Count > 1)
        {
            Report(group, key, owners);
            run.Refused ??= $"'{key}' is owned by {string.Join(" and ", owners)}";
            return null;
        }

        if (guard.Revalidate is not { } rules || side != MoveSide.Standard)
        {
            return new Checked(null);
        }

        if (space.InPlaceOwnersOf(key, owners) is { Count: > 0 } claimants)
        {
            Refuse(group, run, key, $"is also claimed as live data by {string.Join(" and ", claimants)}");
            return null;
        }

        return new Checked(new KeyCheck(space.KindOf(group, owners[0]), rules.RequireExpiry));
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

    // Every delete is one command on the server, which checks the control record of the key's slot and, when asked, the key's type and TTL in the same step. A key the server left is reported and refuses the purge; the rest are deleted.
    private async Task<long> DeleteBatchAsync(string group, List<(string Key, KeyCheck? Check)> batch, DataGuard guard, PurgeRun run)
    {
        if (batch.Count == 0)
        {
            return 0;
        }

        await EnsureAsync(group, guard).ConfigureAwait(false);
        var mode = guard.AllowNoRecord ? DeleteGuard.IdentityOrNoRecord : DeleteGuard.Identity;
        var deletes = batch.Select(item => dataScripts.GuardedDeleteAsync(item.Key, names.ControlFor(group, item.Key), mode, guard.Id, check: item.Check)).ToArray();
        var results = await Task.WhenAll(deletes).ConfigureAwait(false);
        if (results.Any(r => r == MoveScripts.IdentityMismatch))
        {
            throw new PurgeRefusedException(PurgeRefusal.ControlMismatch, $"A key's control record of '{group}' holds another identity than the purge was decided under.");
        }

        long deleted = 0;
        for (var n = 0; n < results.Length; n++)
        {
            if (results[n] >= 0)
            {
                deleted += results[n];
            }
            else
            {
                Refuse(group, run, batch[n].Key, await LeftReasonAsync(batch[n].Key, batch[n].Check, results[n]).ConfigureAwait(false));
            }
        }

        return deleted;
    }

    // Why the server left a key. The type named is read after the refusal and only words the alert: the refusal itself was decided on the server.
    private async Task<string> LeftReasonAsync(string key, KeyCheck? check, long code)
    {
        if (code == MoveScripts.NoKeyExpiry)
        {
            return "has no TTL";
        }

        if (code == MoveScripts.ExpiryUncheckable)
        {
            return "has a TTL that this server cannot check at the delete without scripts";
        }

        if (code != MoveScripts.WrongKind || check is not { } asked)
        {
            return $"was refused by the server with code {code}";
        }

        var type = database is null ? RedisType.None : await database.KeyTypeAsync(connectorPrefix + key, CommandFlags.DemandMaster).ConfigureAwait(false);
        return WrongType(type, asked.Kind) ? WrongTypeReason(type, asked.Kind) : $"is not the {asked.Kind.ToString().ToLowerInvariant()} its cache stores";
    }

    private async Task EnsureAsync(string group, DataGuard guard)
    {
        var held = await stateScripts.GuardAsync(names.State(group), guard.Id, guard.Fence, guard.AllowNoRecord).ConfigureAwait(false);
        if (held != MoveScripts.Written)
        {
            throw held switch
            {
                MoveScripts.LeaseNotHeld => new PurgeRefusedException(PurgeRefusal.LeaseLost, $"The lease of '{group}' is no longer held."),
                MoveScripts.GroupStarted => new PurgeRefusedException(PurgeRefusal.GroupStarted, $"The group '{group}' has started a move, so a missing control record is not proof of an empty group."),
                _ => new PurgeRefusedException(PurgeRefusal.StateMoved, $"The state of '{group}' moved."),
            };
        }
    }

    // A key the purge may delete by its name; Asked is what the server must still find, or null for a delete with no check of the key.
    private readonly record struct Checked(KeyCheck? Asked);

    private sealed class PurgeRun(int batchSize)
    {
        /// <summary>The keys of the managed caches the walk met, deleted or left.</summary>
        public long Owned { get; set; }

        public long Walked { get; set; }

        public List<(string Key, KeyCheck? Check)> Batch { get; } = [with(capacity: batchSize)];

        /// <summary>The first key left in place and why; the purge refuses once its walk is done.</summary>
        public string? Refused { get; set; }

        public long Seen() =>
            Refused is null ? Owned : throw new PurgeRefusedException(PurgeRefusal.UnsafeKey, $"The key {Refused}, so it was left in place and the purge cannot finish.");
    }

    // The distinct keys one walk found that the purge may delete.
    private sealed class Survey(PurgeRun run)
    {
        public PurgeRun Run => run;

        public HashSet<string> Found { get; } = [with(StringComparer.Ordinal)];
    }

    // What a start accepted and what its purges have reserved of it so far, with the count and the reservation the state held when this purge last read or wrote them.
    private sealed class PurgeBudget(long accepted, long spent, PurgeMark mark)
    {
        public long Accepted => accepted;

        public long Spent { get; private set; } = spent;

        public PurgeMark Mark { get; private set; } = mark;

        public long Left => Math.Max(0, accepted - Spent);

        public void Reserve(long reserved, PurgeMark made)
        {
            Spent = reserved;
            Mark = made;
        }

        public void Settle(long kept)
        {
            Spent = kept;
            Mark = Mark with { Count = PurgeMark.Text(kept) };
        }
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