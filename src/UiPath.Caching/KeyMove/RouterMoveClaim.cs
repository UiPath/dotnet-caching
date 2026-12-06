using System.Collections.Concurrent;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class RouterMoveClaim(
    ClaimStore store,
    IDatabase stateDatabase,
    IAcquisitionTokens tokens,
    KeyMoveStateOptions options,
    TimeProvider time,
    Action<KeyMoveAlert>? alert = null,
    (InstanceClaimEvidence Evidence, RecordSide Side)? instance = null,
    Func<string, RedisKey>? stateKey = null) : IMoveClaim
{
    public const string ConflictReason = "claim_conflict";

    private const string Descriptor = "rt";
    private readonly ConcurrentDictionary<string, (string Token, long Since)> _pending = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, (string Token, GenerationPair Generations)> _opened = new(StringComparer.Ordinal);

    public bool BindsPublication => instance is not null;

    public async Task<string?> AcquireTokenAsync(string group, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (fence is null)
        {
            return null;
        }

        try
        {
            if (await tokens.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } held)
            {
                return await tokens.HoldsAsync(group, held.Token, fence, cancellationToken).ConfigureAwait(false) == AcquisitionHold.Owned ? held.Token : null;
            }

            var token = MoveScripts.NewNonce();
            return await HeldAsync(fence, cancellationToken).ConfigureAwait(false)
                && await tokens.WriteAsync(group, token, fence, cancellationToken).ConfigureAwait(false) ? token : null;
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return null;
        }
    }

    public async Task<ClaimOutcome> PendAsync(string group, string token, string descriptor, LeaseFence? fence, CancellationToken cancellationToken)
    {
        try
        {
            if (fence is null || await tokens.HoldsAsync(group, token, fence, cancellationToken).ConfigureAwait(false) != AcquisitionHold.Owned)
            {
                return ClaimOutcome.Failed;
            }

            var before = instance is { } topology ? await topology.Evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) : null;
            if (instance is not null && before is null)
            {
                return ClaimOutcome.Failed;
            }

            var pending = new ClaimValue(ClaimGrammar.Pending, token, descriptor, string.Empty);
            var code = await PendCodeAsync(group, pending, cancellationToken).ConfigureAwait(false);
            if (code == ClaimCodes.TokenSpent)
            {
                await tokens.ClearOwnedAsync(group, token, uncertaintyOnly: false, fence, cancellationToken).ConfigureAwait(false);
            }

            var outcome = Map(code);
            if (outcome != ClaimOutcome.Done || before is not { } generation)
            {
                return outcome;
            }

            return await VerifyPendAsync(group, pending, generation, fence, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return ClaimOutcome.Failed;
        }
    }

    public async Task<ClaimOutcome> OpenAsync(string group, string token, bool restore, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (instance is not { } topology)
        {
            return await WriteAsync(fence, () => store.OpenAsync(Field(group), token, Descriptor, restore), cancellationToken).ConfigureAwait(false);
        }

        _opened.TryRemove(group, out _);
        if (await topology.Evidence.ReadGenerationsAsync(cancellationToken).ConfigureAwait(false) is not { } before ||
            await topology.Evidence.ReadAsync(before, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return ClaimOutcome.Failed;
        }

        var (here, other) = topology.Side == RecordSide.Src ? (pair.Src, pair.Dst) : (pair.Dst, pair.Src);
        var field = Field(group);
        var pending = InstanceClaimEvidence.CheckSingle(here, other, field, token, open: false, restore);
        if (pending != ClaimOutcome.Done)
        {
            return pending;
        }

        var outcome = await WriteAsync(
            fence,
            () => restore ? store.RestoreOpenAsync(field, token, Descriptor, here) : store.OpenAsync(field, token, Descriptor, restore: false),
            cancellationToken).ConfigureAwait(false);
        if (outcome != ClaimOutcome.Done)
        {
            return outcome;
        }

        outcome = await CheckInstanceAsync(before, group, token, open: true, cancellationToken).ConfigureAwait(false);
        if (outcome == ClaimOutcome.Done)
        {
            _opened[group] = (token, before);
        }

        return outcome;
    }

    public async Task<TransitionResult?> CommitGuardAsync(string group, string token, ConnectionProof? marker, CancellationToken cancellationToken)
    {
        if (instance is not { } topology)
        {
            return null;
        }

        // DURABLE pins only the state primary, so the claim must live on that primary.
        if (!await CanBindPublicationAsync(group, cancellationToken).ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: KeyMoveGateIds.ClaimPrimarySplit);
        }

        if (marker is { } proof && _opened.TryGetValue(group, out var opened) && opened.Token == token
            && (topology.Side == RecordSide.Src ? opened.Generations.Src : opened.Generations.Dst).Includes(proof.RunId, proof.ReplicationId)
            && await CheckInstanceAsync(opened.Generations, group, token, open: true, cancellationToken).ConfigureAwait(false) == ClaimOutcome.Done)
        {
            return null;
        }

        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the claim or cross-instance evidence changed before commit");
    }

    public async Task<bool> CanBindPublicationAsync(string group, CancellationToken cancellationToken)
    {
        if (instance is null)
        {
            return true;
        }

        if (stateKey is null)
        {
            return false;
        }

        try
        {
            var claim = await store.MasterEndpointAsync(cancellationToken).ConfigureAwait(false);
            var state = await stateDatabase.IdentifyEndpointAsync(stateKey(group), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
            return claim is not null && EndPointMatch.Same(claim, state);
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return false;
        }
    }

    public Task<ClaimOutcome> ReopenAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) =>
        WriteAsync(fence, () => store.ReopenAsync(Field(group), token), cancellationToken);

    public Task<ClaimOutcome> CertifyAsync(string group, string token, long ep, string terminal, LeaseFence? fence, CancellationToken cancellationToken) =>
        WriteAsync(fence, () => store.CertifyAsync(Field(group), token, ep, terminal == KeyMoveStates.Done), cancellationToken);

    public Task<ClaimOutcome> ReleaseIdleAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken) =>
        WriteAsync(fence, () => store.IdleAsync(Field(group), token), cancellationToken);

    public async Task<ClaimStatus> StatusAsync(string group, string token, CancellationToken cancellationToken)
    {
        try
        {
            var stored = await store.ReadFieldAsync(Field(group), cancellationToken).ConfigureAwait(false);
            return ClaimGrammar.Parse(stored) switch
            {
                { Status: ClaimGrammar.Pending } value when value.Token == token => ClaimStatus.Pending,
                { Status: ClaimGrammar.Open } value when value.Token == token => ClaimStatus.Open,
                { IsMalformed: true } => ClaimStatus.Unknown,
                _ => ClaimStatus.Absent,
            };
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return ClaimStatus.Unknown;
        }
    }

    public async Task<ClaimOutcome> DropAsync(string group, LeaseFence? fence, CancellationToken cancellationToken)
    {
        try
        {
            var field = Field(group);
            var value = await store.ReadFieldAsync(field, cancellationToken).ConfigureAwait(false);
            if (value is null)
            {
                return ClaimOutcome.Done;
            }

            if (ClaimGrammar.Parse(value) is not { IsLive: false, IsMalformed: false } || !await HeldAsync(fence, cancellationToken).ConfigureAwait(false))
            {
                return ClaimOutcome.Refused;
            }

            return Map(await store.DropAsync(field, value, "remove group").WaitAsync(cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return ClaimOutcome.Failed;
        }
    }

    public async Task<ClaimOutcome> RefreshAsync(string group, StateRecord? state, LeaseFence? fence, CancellationToken cancellationToken)
    {
        try
        {
            var value = ClaimGrammar.Parse(await store.ReadFieldAsync(Field(group), cancellationToken).ConfigureAwait(false));
            if (value is { IsMalformed: true })
            {
                _pending.TryRemove(group, out _);
                alert?.Invoke(new KeyMoveAlert(group, "claim_malformed", "The group's Redis claim is outside the claim grammar."));
                return NeedsClaim(state) ? ClaimOutcome.Refused : ClaimOutcome.Done;
            }

            if (value is { Status: ClaimGrammar.Pending } pending && state?.Claim != pending.Token)
            {
                if (NeedsClaim(state))
                {
                    return ClaimOutcome.Refused;
                }

                await ReleaseOrphanAsync(group, pending.Token, fence, cancellationToken).ConfigureAwait(false);
                return ClaimOutcome.Done;
            }

            _pending.TryRemove(group, out _);
            if (state is { Durable: true, State: KeyMoveStates.Off } && value is { Status: ClaimGrammar.Pending or ClaimGrammar.Idle, Cert.Length: 0 } && state.Claim == value.Token)
            {
                return await SettleAbandonedPendAsync(group, state, value, fence, cancellationToken).ConfigureAwait(false);
            }

            return await ReconcileAsync(group, state, value, fence, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            alert?.Invoke(new KeyMoveAlert(group, "claim_unreadable", ex.GetType().Name));
            return NeedsClaim(state) ? ClaimOutcome.Failed : ClaimOutcome.Done;
        }
    }

    private static ClaimOutcome Map(long code) => InstanceMoveClaim.Map(new ClaimResult(code, ClaimDurability.NoReplica));

    private static string Field(string group) => $"{Descriptor}:{group}";

    private static bool Unavailable(Exception exception) =>
        exception is RedisException or RedisCommandException or TimeoutException or ObjectDisposedException or ClaimNotAppliedException;

    private static bool NeedsClaim(StateRecord? state) =>
        state is { Durable: true, Claim.Length: > 0, State: not KeyMoveStates.Off } && state.Field(StateFields.ColdStart).Length == 0;

    private static bool NeedsSettlement(StateRecord state, ClaimValue? value) =>
        (state.State == KeyMoveStates.Done && state.Swept == state.Id && value?.Status != ClaimGrammar.Closed)
        || (state.State == KeyMoveStates.Off && value is { Status: ClaimGrammar.Open } && state.Claim == value.Token
            && state.Release == $"{value.Token}:{state.Ep}:{KeyMoveStates.Off}");

    private Task<ClaimOutcome> CheckInstanceAsync(GenerationPair generation, string group, string token, bool open, CancellationToken cancellationToken)
    {
        var (evidence, side) = instance.GetValueOrDefault();
        return evidence.CheckSingleAsync(generation, side, Field(group), token, open, restore: false, cancellationToken);
    }

    private async Task<long> PendCodeAsync(string group, ClaimValue pending, CancellationToken cancellationToken)
    {
        var field = Field(group);
        try
        {
            return await store.PendAsync(field, pending.Token, pending.Descriptor, string.Empty).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (instance is not null && Unavailable(ex))
        {
            return await store.ReadFieldAsync(field, cancellationToken).ConfigureAwait(false) == pending.Text ? ClaimCodes.AlreadyDone : ClaimCodes.FallbackExhausted;
        }
    }

    private async Task<ClaimOutcome> VerifyPendAsync(string group, ClaimValue pending, GenerationPair generation, LeaseFence fence, CancellationToken cancellationToken)
    {
        var result = await CheckInstanceAsync(generation, group, pending.Token, open: false, cancellationToken).ConfigureAwait(false);
        // TRANSIT consumes pt. Only its current owner may retire an exact provisional PEND.
        if (result == ClaimOutcome.Refused
            && await tokens.HoldsAsync(group, pending.Token, fence, cancellationToken).ConfigureAwait(false) == AcquisitionHold.Owned
            && InstanceMoveClaim.Map(await store.IdleIfAsync(Field(group), pending).ConfigureAwait(false)) == ClaimOutcome.Done)
        {
            await tokens.ClearOwnedAsync(group, pending.Token, uncertaintyOnly: false, fence, cancellationToken).ConfigureAwait(false);
        }

        return result;
    }

    private async Task ReleaseOrphanAsync(string group, string token, LeaseFence? fence, CancellationToken cancellationToken)
    {
        var now = time.GetTimestamp();
        var (_, since) = _pending.AddOrUpdate(group, (token, now), (_, seen) => seen.Token == token ? seen : (token, now));
        if (time.GetElapsedTime(since, now) < options.ClaimPendHold
            || !Settled(group, await ReleaseIdleAsync(group, token, fence, cancellationToken).ConfigureAwait(false)))
        {
            return;
        }

        _pending.TryRemove(group, out _);
        if (await tokens.HoldsAsync(group, token, fence, cancellationToken).ConfigureAwait(false) == AcquisitionHold.Owned)
        {
            await tokens.ClearOwnedAsync(group, token, uncertaintyOnly: false, fence, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<ClaimOutcome> SettleAbandonedPendAsync(string group, StateRecord state, ClaimValue value, LeaseFence? fence, CancellationToken cancellationToken)
    {
        var released = await WriteAsync(fence, () => store.IdleIfAsync(Field(group), value, confirm: true), cancellationToken).ConfigureAwait(false);
        if (released == ClaimOutcome.Done && !await tokens.ClearReleasedAsync(group, state, fence, cancellationToken).ConfigureAwait(false))
        {
            return ClaimOutcome.Failed;
        }

        return released;
    }

    private async Task<ClaimOutcome> ReconcileAsync(string group, StateRecord? state, ClaimValue? value, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (state is null && value is { Status: ClaimGrammar.Open })
        {
            alert?.Invoke(new KeyMoveAlert(group, "claim_orphan", "The group's Redis claim is open and its state is missing."));
        }

        if (state is not { Durable: true, Claim.Length: > 0 } || state.Field(StateFields.ColdStart).Length > 0)
        {
            return ClaimOutcome.Done;
        }

        if (state.HoldOp == ConflictReason)
        {
            return ClaimOutcome.Refused;
        }

        if (state.State != KeyMoveStates.Off)
        {
            var restored = await EnsureClaimAsync(group, state, value, fence, cancellationToken).ConfigureAwait(false);
            if (!Settled(group, restored))
            {
                return restored;
            }
        }

        if (NeedsSettlement(state, value))
        {
            await SettleTerminalAsync(group, state, fence, cancellationToken).ConfigureAwait(false);
        }

        return ClaimOutcome.Done;
    }

    private Task<ClaimOutcome> EnsureClaimAsync(string group, StateRecord state, ClaimValue? value, LeaseFence? fence, CancellationToken cancellationToken) =>
        value switch
        {
            null or { Status: ClaimGrammar.Idle } => OpenAsync(group, state.Claim, restore: true, fence, cancellationToken),
            { Status: ClaimGrammar.Pending } when value.Token == state.Claim => OpenAsync(group, state.Claim, restore: false, fence, cancellationToken),
            { Status: ClaimGrammar.Open } when value.Token == state.Claim => Task.FromResult(ClaimOutcome.Done),
            { Status: ClaimGrammar.Closed } when value.Token == state.Claim && state.State == KeyMoveStates.Done => Task.FromResult(ClaimOutcome.Done),
            _ => Task.FromResult(ClaimOutcome.Refused),
        };

    private async Task SettleTerminalAsync(string group, StateRecord state, LeaseFence? fence, CancellationToken cancellationToken)
    {
        var token = state.Claim;
        if (!Settled(group, await CertifyAsync(group, token, state.Ep, state.State, fence, cancellationToken).ConfigureAwait(false)))
        {
            return;
        }

        var outcome = state.State == KeyMoveStates.Off
            ? await ReleaseIdleAsync(group, token, fence, cancellationToken).ConfigureAwait(false)
            : await WriteAsync(fence, () => store.CloseAsync(Field(group), token), cancellationToken).ConfigureAwait(false);
        Settled(group, outcome);
    }

    private bool Settled(string group, ClaimOutcome outcome)
    {
        if (outcome == ClaimOutcome.DoneUnconfirmed)
        {
            alert?.Invoke(new KeyMoveAlert(group, "wait_skipped", "claim"));
        }

        return outcome is ClaimOutcome.Done or ClaimOutcome.DoneUnconfirmed;
    }

    private async Task<ClaimOutcome> WriteAsync(LeaseFence? fence, Func<Task<ClaimResult>> write, CancellationToken cancellationToken)
    {
        try
        {
            // The app claim and group lease can occupy different slots. The claim script fences by acquisition token.
            return await HeldAsync(fence, cancellationToken).ConfigureAwait(false)
                ? InstanceMoveClaim.Map(await write().WaitAsync(cancellationToken).ConfigureAwait(false))
                : ClaimOutcome.Failed;
        }
        catch (Exception ex) when (Unavailable(ex))
        {
            return ClaimOutcome.Failed;
        }
    }

    private async Task<bool> HeldAsync(LeaseFence? fence, CancellationToken cancellationToken) =>
        fence is not null && await stateDatabase.StringGetAsync(fence.Key, CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false) == fence.Token;
}
