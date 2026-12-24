using System.Diagnostics.Metrics;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveSweepTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const int SweepSteps = 60;

    [Fact]
    public async Task A_move_with_no_replica_count_set_confirms_its_sweep()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UnsetReplicaCount = true });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in new[] { (KeyMoveStates.Preparing, Copying), (KeyMoveStates.Copying, Copying), (KeyMoveStates.Copied, Copied) })
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        var confirmed = false;
        var modes = await ReplicaModeKeysAsync(fleet.LibraryPrefix);
        var judgedByStoredModes = false;

        // The sides differ, so a sweep that took the rule of the source would not confirm on a pair with no replica.
        await StoreSourceModeAsync(modes, TwoServerFixture.Replicas == "0" ? "confirmed" : "unconfirmed");

        // The step that confirms the sweep comes before the one that drops the replica modes.
        for (var i = 0; i < SweepSteps && !(confirmed && modes.Count == 0); i++)
        {
            await fleet.StepUntilAsync(_ => true);
            var state = await fleet.StateAsync();
            confirmed = state.Swept == state.Id && !SweepIsPending();
            modes = await ReplicaModeKeysAsync(fleet.LibraryPrefix);
            judgedByStoredModes |= confirmed && modes.Count > 0;
        }

        confirmed.Should().BeTrue("the sweep of a done move is confirmed: " + fleet.Diagnostics());
        judgedByStoredModes.Should().BeTrue("the sweep is confirmed while the modes are stored: " + fleet.Diagnostics());
        modes.Should().BeEmpty(fleet.Diagnostics());
        (await fleet.ClaimsAsync()).Should().OnlyContain(claim => IsClosed(claim), fleet.Diagnostics());
    }

    // The gauge holds a group for as long as its stored sweep marker is not confirmed.
    private static bool SweepIsPending()
    {
        var pending = false;
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, subscriber) =>
            {
                if (instrument.Meter.Name == KeyMoveTelemetry.MeterName && instrument.Name == KeyMoveTelemetry.SweepPendingInstrument)
                {
                    subscriber.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<double>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
            {
                pending |= tag.Key == "group" && InstanceMoveFleet.Group.Equals(tag.Value);
            }
        });
        listener.Start();
        listener.RecordObservableInstruments();
        return pending;
    }

    private static async Task StoreSourceModeAsync(List<string> modes, string mode)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        var source = modes.Single(key => key.EndsWith(":src", StringComparison.Ordinal));
        (await mux.GetDatabase().StringSetAsync(source, mode, when: When.Exists)).Should().BeTrue();
    }

    private static bool IsClosed(string claim) => claim.StartsWith(ClaimGrammar.Closed + "|", StringComparison.Ordinal);

    private static async Task<List<string>> ReplicaModeKeysAsync(string libraryPrefix)
    {
        var keys = new List<string>();
        foreach (var endpoint in new[] { TwoServerFixture.Src!, TwoServerFixture.Dst! })
        {
            await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
            await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: libraryPrefix + "*:replicas:*"))
            {
                keys.Add(key.ToString());
            }
        }

        return keys;
    }
}
