using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class DoneSweepRuleTests(RedisContainerFixture fixture)
{
    private const string ScanSource = "test-unit";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // With no count set and no replica listed. The node's probe says a replica answers a wait, so a side with no stored mode waits by it.
    [Theory]
    [InlineData("none", 0, true)]
    [InlineData("unconfirmed", 0, true)]
    [InlineData("confirmed", 1, true)]
    [InlineData("confirmed", 0, false)]
    [InlineData("unreadable", 0, false)]
    [InlineData("unreadable_after_unconfirmed", 0, true)]
    [InlineData("no_instance_move", 1, false)]
    public async Task The_marker_write_follows_the_stored_mode_of_the_side(string stored, int answered, bool confirmed)
    {
        await using var run = await RunAsync(answered);
        var rules = await Run.RulesAsync(stored);
        var state = await run.SeedAsync(swept: true);
        var sweep = new DoneSweep(null!, run.Kit.Topology, run.Kit.ControlDb, run.Kit.Names, null!, run.Kit.Options, run.Kit.Time) { Replicas = rules };

        (await sweep.CompleteAsync(run.Kit.Group, state, run.Fence, Ct)).Should().Be(confirmed);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    public async Task A_delete_of_the_sweep_with_no_stored_mode_waits_by_the_probe(int answered, bool confirmed)
    {
        await using var run = await RunAsync(answered);
        var rules = await Run.RulesAsync("none");
        var state = await run.SeedAsync(swept: false);
        var units = new MultiplexerScanUnits(() => run.Kit.Mux);
        var sweep = new DoneSweep(units, run.Kit.Topology, run.Kit.ControlDb, run.Kit.Names, new FakeKeySpace("std", run.Kit.Group + ":residue:"), run.Kit.Options, run.Kit.Time) { Replicas = rules };
        var since = run.Kit.Time.GetTimestamp();

        // The deletes are confirmed by rewriting the id of each control record.
        foreach (var slot in run.Kit.Names.SlotSet())
        {
            await run.Kit.ControlDb.HashSetAsync(run.Kit.Names.Control(run.Kit.Group, slot), StateFields.Id, state.Id);
        }

        await CleanPassAsync();

        // The clean first pass starts the lag window the confirming pass waits for.
        await sweep.WorkAsync(run.Kit.Group, state, Ct);
        run.Kit.Time.Advance(run.Kit.Options.ReplicaLagMax);
        await CleanPassAsync();

        (await sweep.CompleteAsync(run.Kit.Group, state, run.Fence, Ct)).Should().Be(confirmed);

        async Task CleanPassAsync()
        {
            var work = (await sweep.WorkAsync(run.Kit.Group, state, Ct))!;
            foreach (var unit in work.Units)
            {
                await run.Kit.ControlDb.StringSetAsync(
                    run.Kit.Names.UnitPass(run.Kit.Group, unit.Id, work.Phase, state.Ep),
                    PassRecord.Text(state.Id, state.Ep, run.Kit.Time.GetElapsedTime(since).Ticks, 0, ScanSource, work.Plan));
            }
        }
    }

    private async Task<Run> RunAsync(int answered)
    {
        var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions());
        kit.Topology.Role = () => FakeRoles.Master(0);
        kit.Topology.Wait = (_, _) => answered;
        var fence = new LeaseFence(kit.Names.Lead(kit.Group), MoveScripts.NewNonce());
        await kit.ControlDb.StringSetAsync(fence.Key, fence.Token);
        return new Run(kit, fence);
    }

    private sealed class Run(StateKit kit, LeaseFence fence) : IAsyncDisposable
    {
        public StateKit Kit => kit;

        public LeaseFence Fence => fence;

        public static async Task<ReplicaRules?> RulesAsync(string stored)
        {
            if (stored == "no_instance_move")
            {
                return null;
            }

            var modes = new StoredModes
            {
                Stored = stored switch
                {
                    "confirmed" => ReplicaMode.Confirmed,
                    "unconfirmed" or "unreadable_after_unconfirmed" => ReplicaMode.Unconfirmed,
                    _ => null,
                },
            };
            var rules = new ReplicaRules(modes, _ => true);
            if (stored == "unreadable_after_unconfirmed")
            {
                await rules.OfAsync(RecordSide.Dst);
            }

            modes.Unreadable = stored.StartsWith("unreadable", StringComparison.Ordinal);
            return rules;
        }

        public async Task<StateRecord> SeedAsync(bool swept)
        {
            var id = MoveScripts.NewNonce();
            await kit.ControlDb.HashSetAsync(
                kit.StateKey,
                [
                    new(StateFields.State, KeyMoveStates.Done),
                    new(StateFields.Id, id),
                    new(StateFields.Ep, 1),
                    new(StateFields.Durable, 1),
                    new(StateFields.Swept, swept ? id : string.Empty),
                ]);
            return StateRecord.Parse(await kit.ControlDb.HashGetAllAsync(kit.StateKey))!;
        }

        public async ValueTask DisposeAsync()
        {
            await kit.ControlDb.KeyDeleteAsync(fence.Key);
            await kit.DisposeAsync();
        }
    }

    private sealed class StoredModes : IReplicaModes
    {
        public ReplicaMode? Stored { get; init; }

        public bool Unreadable { get; set; }

        public Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
            Unreadable ? Task.FromException<ReplicaMode?>(new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent)) : Task.FromResult(Stored);

        public Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<bool> ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
