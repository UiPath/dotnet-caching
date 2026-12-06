using System.Globalization;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal async Task<InitResult> InitAsync(string group, string caches, string cacheSet, MoveScripts stateScripts, CancellationToken cancellationToken)
    {
        var key = placement.State(group).Key;
        var timestamp = time.GetUtcNow().ToUnixTimeMilliseconds();
        if (await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } stored)
        {
            return await RefreshOffAsync(stored).ConfigureAwait(false);
        }

        var lease = placement.CreateLeaderLease(group, options, time);
        if (!await lease.TryHoldAsync().ConfigureAwait(false))
        {
            return new InitResult(MoveScripts.LeaseNotHeld, 0, string.Empty);
        }

        try
        {
            return await BootstrapAsync().ConfigureAwait(false);
        }
        finally
        {
            await lease.ReleaseAsync().ConfigureAwait(false);
        }

        async Task<InitResult> RefreshOffAsync(StateRecord state)
        {
            (string Field, string Value)[] updates = [(StateFields.Caches, caches), (StateFields.CacheSet, cacheSet), (StateFields.Updated, timestamp.ToString(CultureInfo.InvariantCulture))];
            var code = state is { Durable: true, State: KeyMoveStates.Off } &&
                await stateScripts.FieldsAsync(key, state.Id, updates, []).ConfigureAwait(false) == MoveScripts.Written
                ? MoveScripts.StateRefreshed
                : MoveScripts.StateNotInitial;
            return new InitResult(code, state.Ep, state.Id);
        }

        async Task<InitResult> BootstrapAsync()
        {
            if (await CaptureEmptyBootstrapAdmissionAsync(group, cancellationToken).ConfigureAwait(false) is not { } admission)
            {
                return new InitResult(MoveScripts.StateNotInitial, 0, string.Empty);
            }

            var ep = await stateScripts.ServerMicrosecondsAsync(key).ConfigureAwait(false);
            var id = MoveScripts.NewNonce();
            var previous = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id);
            var target = new StateTarget(KeyMoveStates.Off, "none", 0, ep, id, previous, timestamp, Caches: (caches, cacheSet), Set: [(StateFields.FreshInstance, id)]);
            var sequence = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
            var result = await RunAsync(group, StateExpectation.Absent, BindBootstrapAdmission(target, admission), sequence, cancellationToken).ConfigureAwait(false);
            return new InitResult(result.Outcome == TransitionOutcome.Completed ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, ep, id);
        }
    }
}
