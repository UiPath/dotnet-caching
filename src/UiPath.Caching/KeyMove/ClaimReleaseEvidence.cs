using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class ClaimReleaseEvidence(IRecordReader records, Func<string, CancellationToken, Task<StateRecord?>> readState)
{
    public async Task<bool> IsPublishedOffAsync(string group, StateRecord expected, CancellationToken cancellationToken) =>
        await PublishedOffAsync(group, expected, cancellationToken).ConfigureAwait(false) == true;

    /// <summary>Whether both controls and the state show <paramref name="expected"/> published; null when a server could not be read.</summary>
    public async Task<bool?> PublishedOffAsync(string group, StateRecord expected, CancellationToken cancellationToken)
    {
        try
        {
            var controls = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
            return controls.Any(record => record.Side == RecordSide.Src) &&
                controls.Any(record => record.Side == RecordSide.Dst) &&
                controls.All(record => MatchesOff(record.Fields, expected)) &&
                await readState(group, cancellationToken).ConfigureAwait(false) is { Durable: true, State: KeyMoveStates.Off } current &&
                current.Identity == expected.Identity && current.Claim == expected.Claim && current.Release == expected.Release;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
        catch (FormatException)
        {
            return false;
        }
    }

    public async Task<bool> IsOrphanAsync(string group, string token, CancellationToken cancellationToken)
    {
        try
        {
            return (await readState(group, cancellationToken).ConfigureAwait(false))?.Claim != token;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            return false;
        }
    }

    private static bool MatchesOff(IReadOnlyDictionary<string, string> fields, StateRecord expected) =>
        fields.GetValueOrDefault(StateFields.Ep) == expected.Ep.ToString(CultureInfo.InvariantCulture) &&
        fields.GetValueOrDefault(StateFields.Id) == expected.Id &&
        fields.GetValueOrDefault(StateFields.State) == KeyMoveStates.Off &&
        fields.GetValueOrDefault(StateFields.Durable) == "1";
}
