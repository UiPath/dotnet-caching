using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The state hash of each group through the view with the connector prefix, and the control record probe of its slots.</summary>
internal sealed class StateStore(IDatabase stateDatabase, MoveKeyNames names, MoveScripts scripts, ControlSampler sampler, TimeProvider time, ContractJournal? journal = null, InstanceTransitionSequence? instanceSequence = null) : IStateReader
{
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const string MovableSuffix = ":movable";
    private const string DuplicateSuffix = ":duplicate";
    private const string UnownedPrefix = "@unowned:";

    private readonly ConcurrentDictionary<(string Group, string Token), (RedisKey? Key, string Reason)> _unconfirmed = new();

    public ContractJournal? Journal { get; } = journal;

    public async Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        var state = await ReadStoredAsync(group, cancellationToken).ConfigureAwait(false);
        return state is null ? null : OverlayContractHold(group, state, await ReadContractsAsync(group, cancellationToken).ConfigureAwait(false));
    }

    public async Task<StateRecord?> ReadForStepAsync(string group, Action<string> alert, CancellationToken cancellationToken)
    {
        var state = await ReadStoredAsync(group, cancellationToken).ConfigureAwait(false);
        var contracts = await ReadContractsAsync(group, cancellationToken).ConfigureAwait(false);
        await RetryContractHoldsAsync(group, state, contracts, alert, cancellationToken).ConfigureAwait(false);
        return state is null ? null : OverlayContractHold(group, state, contracts);
    }

    public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => sampler.ProbeAsync(group, cancellationToken);

    public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => sampler.SampleAsync(group, cancellationToken);

    public Task<long> ServerMicrosecondsAsync(string group) => scripts.ServerMicrosecondsAsync(names.State(group));

    /// <summary>Creates the off state for the managed cache ids <paramref name="cacheIds"/>, or refreshes the set of an off state; any later stage is refused.</summary>
    public async Task<InitResult> InitAsync(string group, IEnumerable<string> cacheIds, CancellationToken cancellationToken)
    {
        var caches = StateRecord.EncodeCaches(cacheIds);
        var cacheSet = StateRecord.HashOfCaches(caches);
        if (instanceSequence is not null)
        {
            return await instanceSequence.InitAsync(group, caches, cacheSet, scripts, cancellationToken).ConfigureAwait(false);
        }

        var sample = await sampler.SampleAsync(group, cancellationToken).ConfigureAwait(false);
        return await scripts.InitAsync(names.State(group), caches, cacheSet, sample?.Ep ?? 0, time.GetUtcNow().ToUnixTimeMilliseconds()).ConfigureAwait(false);
    }

    /// <summary>ALLACK: stores that every fresh node acknowledged <paramref name="id"/>, when it is still the stored identity.</summary>
    public async Task<bool> AllAckAsync(string group, string id, LeaseFence? fence = null, long? t3At = null) =>
        await scripts.AllAckAsync(names.State(group), id, fence, t3At).ConfigureAwait(false) == MoveScripts.Written;

    public async Task<bool> ClearAutomaticHoldAsync(string group, LeaseFence? fence) =>
        await scripts.HoldClearAutomaticAsync(names.State(group), fence).ConfigureAwait(false) == MoveScripts.Written;

    /// <summary>Records a hold on the state side and keeps uncertain keys pending locally until the state side confirms them.</summary>
    public async Task<bool> HoldBrokenContractAsync(string group, string reason, string token, RedisKey? key)
    {
        var index = (group, token);
        var request = (key, reason);
        _unconfirmed[index] = request;
        return await WriteContractHoldAsync(index, request).ConfigureAwait(false);
    }

    public async Task RetryContractHoldsAsync(string group, Action<string> alert, CancellationToken cancellationToken)
    {
        var state = await ReadStoredAsync(group, cancellationToken).ConfigureAwait(false);
        await RetryContractHoldsAsync(group, state, await ReadContractsAsync(group, cancellationToken).ConfigureAwait(false), alert, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Stores a hold with its reason on an existing state; false when the group has no hash.</summary>
    public async Task<bool> SetHoldAsync(string group, HoldKind kind, string reason, LeaseFence? fence = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(reason);
        return await scripts.HoldSetAsync(names.State(group), HoldField(kind), reason, fence).ConfigureAwait(false) == MoveScripts.Written;
    }

    /// <summary>The keys to copy per cache from the stored dry run of one direction, the movable ones and the duplicates a start that tolerates keys purges first; empty when none is stored.</summary>
    public async Task<IReadOnlyDictionary<string, long>> ReadDryRunTotalsAsync(string group, string direction)
    {
        var totals = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var entry in await stateDatabase.HashGetAllAsync(names.DryRun(group, direction), Master).ConfigureAwait(false))
        {
            var field = entry.Name.ToString();
            if (!field.StartsWith(UnownedPrefix, StringComparison.Ordinal) && entry.Value.TryParse(out long count) && CacheOfCopiedField(field) is { } cache)
            {
                totals[cache] = totals.GetValueOrDefault(cache) + count;
            }
        }

        return totals;
    }

    /// <summary>Replaces the stored dry run report of one direction and, with a stamp, sets the <c>dry</c> field; false when the state no longer holds the expected id.</summary>
    public async Task<bool> StoreDryRunAsync(string group, string direction, string id, DryRunStamp? stamp, IReadOnlyList<KeyValuePair<string, string>> fields, TimeSpan life, LeaseFence? fence = null) =>
        await scripts.DryRunStoreAsync(names.State(group), names.DryRun(group, direction), id, stamp?.Encode(), fields, (long)life.TotalMilliseconds, fence).ConfigureAwait(false) == MoveScripts.Written;

    /// <summary>Deletes the operator hold, the automatic hold, or both (<c>Resume</c>); false when the group has no hash.</summary>
    public async Task<bool> ClearHoldAsync(string group, params HoldKind[] kinds)
        => (await ResumeAsync(group, kinds, CancellationToken.None).ConfigureAwait(false)).Resumed;

    /// <summary>The stored state through a view with the connector prefix, for a reader that has no node; null with no record.</summary>
    internal static async Task<StateRecord?> ReadRecordAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken) =>
        StateRecord.Parse(await database.HashGetAllAsync(names.State(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false));

    /// <summary>Handles the first-enable event for an application-registered instance move group.</summary>
    internal Task<InitResult> EnableInstanceMoveAsync(string group, CancellationToken cancellationToken) =>
        instanceSequence?.EnableRegisteredGroupAsync(group, scripts, cancellationToken) ??
        Task.FromResult(new InitResult(MoveScripts.StateNotInitial, 0, string.Empty));

    internal Task<InitResult> ForceInitializeAsync(string group, IEnumerable<string> cacheIds, ForcedInitialization approval, CancellationToken cancellationToken)
    {
        if (instanceSequence is null)
        {
            return Task.FromResult(new InitResult(MoveScripts.StateNotInitial, 0, string.Empty));
        }

        var caches = StateRecord.EncodeCaches(cacheIds);
        return instanceSequence.ForceInitializeAsync(group, caches, StateRecord.HashOfCaches(caches), scripts, approval, cancellationToken);
    }

    internal async Task<ContractResumeResult> ResumeAsync(string group, HoldKind[] kinds, CancellationToken cancellationToken)
    {
        if (kinds.Contains(HoldKind.Automatic) &&
            await ReconcileBeforeResumeAsync(group, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        try
        {
            return await scripts.ResumeHoldAsync(names.State(group), [.. kinds.Select(HoldField)]).ConfigureAwait(false);
        }
        catch (Exception ex) when (ReconciliationUnavailable(ex))
        {
            return new ContractResumeResult(false, [], "Unable to update move state. Restore the state connection and try Resume again.");
        }
    }

    /// <summary>Verifies evidence before retiring it and removes pending fields from a complete journal view.</summary>
    internal async Task<IReadOnlyList<string>> ReconcileContractsAsync(string group, CancellationToken cancellationToken)
    {
        if (Journal is not { } entries)
        {
            return [];
        }

        var state = await ReadStoredAsync(group, cancellationToken).ConfigureAwait(false);
        var evidenceBySide = await entries.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        var outstanding = new HashSet<string>(StringComparer.Ordinal);
        var unresolved = new List<string>();
        var settled = new List<string>();
        foreach (var (side, evidence) in evidenceBySide)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (await ContractReconciledAsync(entries, side, evidence).ConfigureAwait(false) &&
                await entries.RemoveAsync(group, side, evidence).ConfigureAwait(false) == MoveScripts.Written)
            {
                _unconfirmed.TryRemove((group, evidence.Token), out _);
                settled.Add(StateFields.ContractPendingPrefix + evidence.Token);
                continue;
            }

            outstanding.Add(evidence.Token);
            unresolved.Add(((RedisKey)evidence.Data).ToString());
        }

        if (state is not null)
        {
            await ClearOrphanedPendingAsync(group, state, outstanding, settled).ConfigureAwait(false);
        }

        return unresolved;
    }

    // Identity and inventory checks inside a step need the current state without sampling the journal again.
    internal Task<StateRecord?> ReadStoredAsync(string group, CancellationToken cancellationToken) =>
        ReadRecordAsync(stateDatabase, names, group, cancellationToken);

    private static async Task<bool> ContractReconciledAsync(ContractJournal journal, RecordSide side, ContractEvidence evidence)
    {
        try
        {
            return await journal.ReconciledAsync(side, evidence).ConfigureAwait(false);
        }
        catch (Exception ex) when (ReconciliationUnavailable(ex))
        {
            return false;
        }
    }

    private static string HoldField(HoldKind kind) => kind == HoldKind.Operator ? StateFields.HoldOp : StateFields.HoldAuto;

    private static bool ReconciliationUnavailable(Exception exception) => ContractJournal.Unavailable(exception);

    private static string? CacheOfCopiedField(string field)
    {
        foreach (var suffix in new[] { MovableSuffix, DuplicateSuffix })
        {
            if (field.Length > suffix.Length && field.EndsWith(suffix, StringComparison.Ordinal))
            {
                return field[..^suffix.Length];
            }
        }

        return null;
    }

    private async Task<ContractResumeResult?> ReconcileBeforeResumeAsync(string group, CancellationToken cancellationToken)
    {
        var pending = new List<string>();
        string? detail = null;
        try
        {
            pending.AddRange(await ReconcileContractsAsync(group, cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (ReconciliationUnavailable(ex))
        {
            detail = "Unable to verify the contract journal. Restore both move connections and try Resume again.";
        }

        pending.AddRange(_unconfirmed.Where(entry => entry.Key.Group == group && entry.Value.Key.HasValue)
            .Select(entry => entry.Value.Key.GetValueOrDefault().ToString()));
        if (pending.Count == 0 && detail is null)
        {
            return null;
        }

        try
        {
            var fields = await stateDatabase.HashGetAllAsync(names.State(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            pending.AddRange(fields.Where(entry => entry.Name.ToString().StartsWith(StateFields.ContractPendingPrefix, StringComparison.Ordinal))
                .Select(entry => entry.Value.ToString()));
        }
        catch (Exception ex) when (ReconciliationUnavailable(ex))
        {
            detail ??= "Some pending keys could not be read. Restore the state connection and try Resume again.";
        }

        return new ContractResumeResult(false, [.. pending.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)], detail ?? ContractResumeResult.PendingDetail);
    }

    private async Task<IReadOnlyList<(RecordSide Side, ContractEvidence Evidence)>?> ReadContractsAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return Journal is { } entries ? await entries.ReadAsync(group, cancellationToken).ConfigureAwait(false) : [];
        }
        catch (Exception ex) when (ReconciliationUnavailable(ex))
        {
            return null;
        }
    }

    private StateRecord OverlayContractHold(string group, StateRecord state, IReadOnlyList<(RecordSide Side, ContractEvidence Evidence)>? entries)
    {
        state = state with { ContractJournalChecked = Journal is not null };
        if (state.HasContractHold)
        {
            return state;
        }

        if (state.FieldNames?.Any(field => field.StartsWith(StateFields.ContractPendingPrefix, StringComparison.Ordinal)) == true)
        {
            return state with { HoldAuto = StateFields.ContractHoldPrefix + "pending checked write" };
        }

        foreach (var (pending, record) in _unconfirmed)
        {
            if (pending.Group == group)
            {
                return state with { HoldAuto = record.Reason };
            }
        }

        if (entries is null)
        {
            return state with { ContractJournalUnavailable = true };
        }

        return entries.Count == 0 ? state : state with
        {
            HoldAuto = entries[0].Evidence.Reason ?? StateFields.ContractHoldPrefix + "unfinished checked write",
        };
    }

    private async Task ClearOrphanedPendingAsync(string group, StateRecord state, HashSet<string> outstanding, List<string> settled)
    {
        const string prefix = StateFields.ContractPendingPrefix;
        var orphaned = (state.FieldNames ?? []).Where(field => field.StartsWith(prefix, StringComparison.Ordinal) &&
            !outstanding.Contains(field[prefix.Length..]));
        var retired = settled.Concat(orphaned).Distinct(StringComparer.Ordinal).ToArray();
        if (retired.Length > 0)
        {
            // Retire journal evidence first, then fence any earlier tick that might still try to publish it.
            await scripts.FieldsAsync(names.State(group), state.Id, [(StateFields.ContractRevision, MoveScripts.NewNonce())], retired).ConfigureAwait(false);
        }
    }

    private async Task RetryContractHoldsAsync(
        string group,
        StateRecord? state,
        IReadOnlyList<(RecordSide Side, ContractEvidence Evidence)>? entries,
        Action<string> alert,
        CancellationToken cancellationToken)
    {
        var revision = state?.Field(StateFields.ContractRevision) ?? string.Empty;
        foreach (var (index, request) in _unconfirmed)
        {
            if (index.Group == group)
            {
                await RetryAsync(index, request).ConfigureAwait(false);
            }
        }

        foreach (var (_, evidence) in entries ?? [])
        {
            if (evidence.Reason is { } reason && state?.Field(StateFields.ContractPendingPrefix + evidence.Token) == string.Empty)
            {
                await RetryAsync((group, evidence.Token), (evidence.Data, reason)).ConfigureAwait(false);
            }
        }

        async Task RetryAsync((string Group, string Token) index, (RedisKey? Key, string Reason) request)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                if (!await WriteContractHoldAsync(index, request, revision).ConfigureAwait(false))
                {
                    alert("The contract hold could not be stored because the group state is missing.");
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                alert($"The contract hold is still unconfirmed ({ex.Message}).");
            }
        }
    }

    private async Task<bool> WriteContractHoldAsync(
        (string Group, string Token) index, (RedisKey? Key, string Reason) request, string? revision = null)
    {
        var field = request.Key.HasValue ? StateFields.ContractPendingPrefix + index.Token : string.Empty;
        var value = request.Key is { } named ? (RedisValue)(byte[]?)named : RedisValue.EmptyString;
        var held = await scripts.HoldBrokenContractAsync(names.State(index.Group), request.Reason, field, value, revision).ConfigureAwait(false);
        _unconfirmed.TryRemove(new KeyValuePair<(string Group, string Token), (RedisKey? Key, string Reason)>(index, request));
        return held != MoveScripts.ExpectationFailed;
    }
}
