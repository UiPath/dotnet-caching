using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A miss on the source of a cache with no origin, read in a forward one-copy state: it stands only while the source's control records hold the identity it was read under, as a newer one may have moved the key off the source.</summary>
internal static class InstanceSourceMiss
{
    public static bool Checked(StateRecord state, bool noOrigin) =>
        noOrigin && state is { State: KeyMoveStates.Preparing or KeyMoveStates.Switching, Direction: not MoverPasses.Reverse };

    /// <returns>False, with the newer identity noted, when the records moved past the state.</returns>
    public static async Task<bool> StandsAsync(IInstanceMoveRuntime runtime, string group, string logical, StateRecord state, WitnessReadFailures failures)
    {
        try
        {
            if (await runtime.Witness.ControlHoldsAsync(RecordSide.Src, group, logical, state.Id).ConfigureAwait(false))
            {
                return true;
            }
        }
        catch (Exception ex) when (ex is RedisConnectionException or TimeoutException)
        {
            runtime.Breaker.Failed();
            throw;
        }

        failures.Moved();
        return false;
    }
}
