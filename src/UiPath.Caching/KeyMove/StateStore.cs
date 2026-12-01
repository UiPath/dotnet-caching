using System.Collections.Concurrent;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The state hash of each group through the view with no connector prefix, and the control record probe of its slots.</summary>
internal sealed class StateStore(IDatabase stateDatabase, MoveKeyNames names, MoveScripts scripts, ControlSampler sampler, TimeProvider time) : IStateReader
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly ConcurrentDictionary<(string Group, string Token), (RedisKey Key, string Reason)> _unconfirmed = new();

    public async Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        var state = StateRecord.Parse(await stateDatabase.HashGetAllAsync(names.State(group), Master).WaitAsync(cancellationToken).ConfigureAwait(false));
        if (state is null || state.HasContractHold || _unconfirmed.IsEmpty)
        {
            return state;
        }

        foreach (var (pending, record) in _unconfirmed)
        {
            if (pending.Group == group)
            {
                return state with { HoldAuto = record.Reason };
            }
        }

        return state;
    }

    public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => sampler.ProbeAsync(group, cancellationToken);

    public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => sampler.SampleAsync(group, cancellationToken);

    public Task<long> ServerMicrosecondsAsync(string group) => scripts.ServerMicrosecondsAsync(names.State(group));

    /// <summary>X0 for the managed cache ids <paramref name="cacheIds"/>: creates the off state, or refreshes the set of a off state; any later stage is refused.</summary>
    public async Task<InitResult> InitAsync(string group, IEnumerable<string> cacheIds, CancellationToken cancellationToken)
    {
        var caches = StateRecord.EncodeCaches(cacheIds);
        var sample = await sampler.SampleAsync(group, cancellationToken).ConfigureAwait(false);
        return await scripts.InitAsync(names.State(group), caches, StateRecord.HashOfCaches(caches), sample?.Ep ?? 0, time.GetUtcNow().ToUnixTimeMilliseconds()).ConfigureAwait(false);
    }

    /// <summary>ALLACK: stores that every fresh node acknowledged <paramref name="id"/>, when it is still the stored identity.</summary>
    public async Task<bool> AllAckAsync(string group, string id, LeaseFence? fence = null, long? t3At = null) =>
        await scripts.AllAckAsync(names.State(group), id, fence, t3At).ConfigureAwait(false) == MoveScripts.Written;

    public async Task<bool> ClearAutomaticHoldAsync(string group, LeaseFence? fence) =>
        await scripts.HoldClearAutomaticAsync(names.State(group), fence).ConfigureAwait(false) == MoveScripts.Written;

    /// <summary>Records a hold on the state side and keeps uncertain keys pending locally until the state side confirms them.</summary>
    public async Task<bool> HoldBrokenContractAsync(string group, string reason, string token, RedisKey? key)
    {
        if (key is { } pending)
        {
            _unconfirmed[(group, token)] = (pending, reason);
        }

        var field = key.HasValue ? StateFields.ContractPendingPrefix + token : string.Empty;
        var value = key is { } named ? (RedisValue)(byte[]?)named : RedisValue.EmptyString;
        var held = await scripts.HoldBrokenContractAsync(names.State(group), reason, field, value).ConfigureAwait(false) == MoveScripts.Written;
        if (held && key.HasValue)
        {
            _unconfirmed.TryRemove((group, token), out _);
        }

        return held;
    }

    /// <summary>Stores a hold with its reason on an existing state; false when the group has no hash.</summary>
    public async Task<bool> SetHoldAsync(string group, HoldKind kind, string reason, LeaseFence? fence = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(reason);
        return await scripts.HoldSetAsync(names.State(group), HoldField(kind), reason, fence).ConfigureAwait(false) == MoveScripts.Written;
    }

    /// <summary>Replaces the stored dry run report of one direction and, with a stamp, sets the <c>dry</c> field; false when the state no longer holds the expected id.</summary>
    public async Task<bool> StoreDryRunAsync(string group, string direction, string id, DryRunStamp? stamp, IReadOnlyList<KeyValuePair<string, string>> fields, TimeSpan life) =>
        await scripts.DryRunStoreAsync(names.State(group), names.DryRun(group, direction), id, stamp?.Encode(), fields, (long)life.TotalMilliseconds).ConfigureAwait(false) == MoveScripts.Written;

    /// <summary>Deletes the operator hold, the automatic hold, or both (<c>Resume</c>); false when the group has no hash.</summary>
    public async Task<bool> ClearHoldAsync(string group, params HoldKind[] kinds)
    {
        if (kinds.Contains(HoldKind.Automatic) && !_unconfirmed.IsEmpty)
        {
            var pending = _unconfirmed.Where(entry => entry.Key.Group == group).Select(entry => entry.Value.Key.ToString()).ToArray();
            if (pending.Length > 0)
            {
                throw MoveScripts.PendingContractKeys(pending);
            }
        }

        return await scripts.HoldClearAsync(names.State(group), null, [.. kinds.Select(HoldField)]).ConfigureAwait(false) == MoveScripts.Written;
    }

    private static string HoldField(HoldKind kind) => kind == HoldKind.Operator ? StateFields.HoldOp : StateFields.HoldAuto;
}
