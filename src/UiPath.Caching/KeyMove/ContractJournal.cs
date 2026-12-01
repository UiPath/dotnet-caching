using System.Text.Json;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Data-side write intents that survive a leader change independently of the group state.</summary>
internal sealed class ContractJournal(Func<RecordSide, (IDatabase Database, MoveScripts Scripts, MoveKeyNames Names)> onSide, TimeProvider? time = null)
{
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const int PageSize = 128;

    public ContractJournal(
        (IDatabase Database, MoveScripts Scripts, MoveKeyNames Names) source,
        (IDatabase Database, MoveScripts Scripts, MoveKeyNames Names) destination)
        : this(side => side == RecordSide.Src ? source : destination)
    {
    }

    public async Task<CheckedJournalWrite?> PrepareAsync(string group, RecordSide side, ContractEvidence intent)
    {
        if (intent.PeerData is { } peer)
        {
            var (peerDatabase, _, peerNames) = onSide(Other(side));
            // The mover's direction is bound to the committed control identity on both sides. A delayed command from an earlier direction fails its local identity check.
            // The peer check discovers outstanding intent from earlier attempts. Same-identity multi-side application writes still need their witness protocol.
            if (await peerDatabase.HashExistsAsync(peerNames.ContractJournal(group, peer), Convert.ToBase64String(peer), Master).ConfigureAwait(false))
            {
                return null;
            }
        }

        var (db, _, names) = onSide(side);
        if (names.NeedsContractSlotIndex)
        {
            // Index first. An unused slot is harmless if the caller stops here; an unindexed intent would be invisible.
            await db.SetAddAsync(names.ContractSlotIndex(group), names.SlotOfContractKey(intent.Data), Master).ConfigureAwait(false);
        }

        return new CheckedJournalWrite(names.ContractJournal(group, intent.Data), Field(intent), JsonSerializer.Serialize(intent));
    }

    public Task MarkFailedAsync(string group, RecordSide side, ContractEvidence intent, string reason)
    {
        var (_, scripts, names) = onSide(side);
        return scripts.ReplaceContractIntentAsync(names.ContractJournal(group, intent.Data), Field(intent), JsonSerializer.Serialize(intent), JsonSerializer.Serialize(intent with { Reason = reason }));
    }

    public Task<long> RemoveAsync(string group, RecordSide side, ContractEvidence intent)
    {
        var (_, scripts, names) = onSide(side);
        return scripts.SettleContractIntentAsync(
            names.ContractJournal(group, intent.Data),
            names.ContractTokens(group, intent.Data),
            Field(intent),
            JsonSerializer.Serialize(intent),
            intent.Tokens,
            intent.RetryMilliseconds,
            (time ?? TimeProvider.System).GetUtcNow().ToUnixTimeMilliseconds());
    }

    public async Task<IReadOnlyList<(RecordSide Side, ContractEvidence Evidence)>> ReadAsync(string group, CancellationToken cancellationToken)
    {
        var intents = new List<(RecordSide, ContractEvidence)>();
        await ReadSideAsync(RecordSide.Src).ConfigureAwait(false);
        await ReadSideAsync(RecordSide.Dst).ConfigureAwait(false);
        return intents;

        async Task ReadSideAsync(RecordSide side)
        {
            var (database, _, names) = onSide(side);
            foreach (var slot in await SlotsAsync(database, names, group, cancellationToken).ConfigureAwait(false))
            {
                await foreach (var entry in database.HashScanAsync(names.ContractJournalAt(group, slot), pageSize: PageSize, flags: Master).WithCancellation(cancellationToken).ConfigureAwait(false))
                {
                    var evidence = JsonSerializer.Deserialize<ContractEvidence>(((byte[]?)entry.Value)!) ??
                        throw new FormatException("The move contract journal contains an empty intent.");
                    intents.Add((side, evidence));
                }
            }
        }
    }

    public async Task<bool> ReconciledAsync(RecordSide side, ContractEvidence evidence)
    {
        var (database, scripts, _) = onSide(side);
        if (await scripts.CheckedTokenAgreesAsync(evidence.Data, evidence.Tokens, evidence.Token, evidence.Value).ConfigureAwait(false))
        {
            return true;
        }

        if (evidence.Reason is null && evidence.HasPrior &&
            await scripts.CheckedTokenAgreesAsync(evidence.Data, evidence.Tokens, evidence.Token, evidence.Prior, present: false).ConfigureAwait(false))
        {
            return true;
        }

        if (evidence.PeerData is not { } peer)
        {
            return false;
        }

        var (peerDatabase, _, _) = onSide(Other(side));
        var exists = await Task.WhenAll(
            database.KeyExistsAsync((RedisKey)evidence.Data, Master),
            peerDatabase.KeyExistsAsync((RedisKey)peer, Master)).ConfigureAwait(false);
        return !exists[0] && !exists[1];
    }

    public async Task<bool> CompleteAsync(string group, CancellationToken cancellationToken)
    {
        if (await HasUnfinishedAsync(group, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        return await CompleteSideAsync(RecordSide.Src, group, cancellationToken).ConfigureAwait(false) &&
            await CompleteSideAsync(RecordSide.Dst, group, cancellationToken).ConfigureAwait(false) &&
            !await HasUnfinishedAsync(group, cancellationToken).ConfigureAwait(false);
    }

    public async Task<bool> HasUnfinishedAsync(string group, CancellationToken cancellationToken)
    {
        return await SideHasUnfinishedAsync(RecordSide.Src).ConfigureAwait(false) ||
            await SideHasUnfinishedAsync(RecordSide.Dst).ConfigureAwait(false);

        async Task<bool> SideHasUnfinishedAsync(RecordSide side)
        {
            var (database, _, names) = onSide(side);
            foreach (var slot in await SlotsAsync(database, names, group, cancellationToken).ConfigureAwait(false))
            {
                if (await database.HashLengthAsync(names.ContractJournalAt(group, slot), Master).WaitAsync(cancellationToken).ConfigureAwait(false) > 0)
                {
                    return true;
                }
            }

            return false;
        }
    }

    internal static bool Unavailable(Exception exception) => exception is RedisException or TimeoutException or ObjectDisposedException or FormatException or JsonException;

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    private static string Field(ContractEvidence intent) => Convert.ToBase64String(intent.Data);

    private static async Task<int[]> SlotsAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken)
    {
        if (!names.NeedsContractSlotIndex)
        {
            return [names.FixedContractSlot];
        }

        var slots = await database.SetMembersAsync(names.ContractSlotIndex(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        return [.. slots.Select(static slot => (int)slot)];
    }

    private async Task<bool> CompleteSideAsync(RecordSide side, string group, CancellationToken cancellationToken)
    {
        var (database, scripts, names) = onSide(side);
        foreach (var slot in await SlotsAsync(database, names, group, cancellationToken).ConfigureAwait(false))
        {
            var journal = names.ContractJournalAt(group, slot);
            var inventory = names.ContractTokensAt(group, slot);
            var batch = new List<RedisValue>(PageSize);
            await foreach (var entry in database.SortedSetScanAsync(inventory, pageSize: PageSize, flags: Master).WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                batch.Add(entry.Element);
                if (batch.Count < PageSize)
                {
                    continue;
                }

                if (!await scripts.DeleteSettledTokenBatchAsync(journal, inventory, [.. batch]).ConfigureAwait(false))
                {
                    return false;
                }

                batch.Clear();
            }

            if (batch.Count > 0 && !await scripts.DeleteSettledTokenBatchAsync(journal, inventory, [.. batch]).ConfigureAwait(false))
            {
                return false;
            }
        }

        // Keep the bounded slot index. A writer may have registered its slot before submitting the atomic effect on that slot's primary.
        return true;
    }
}
