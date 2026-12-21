using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader's progress gauges: the stage it reads, how long the group has been in it, the time spent in a stage it saw end, and the dry-run totals.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverProgressTests(RedisContainerFixture fixture)
{
    private const string GroupTag = "group";

    private static readonly string[] LeaderInstruments = [KeyMoveTelemetry.StageInstrument, KeyMoveTelemetry.StageDurableInstrument, KeyMoveTelemetry.StageAgeInstrument, KeyMoveTelemetry.KeysTotalInstrument, KeyMoveTelemetry.KeysLeftInstrument];

    [Fact]
    public async Task The_leader_reports_the_stage_it_reads_with_its_age_hold_and_durability()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        var state = await kit.StateAsync();
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(30));

        await kit.Driver.StepAsync(kit.Group, CancellationToken.None);

        var observed = reader.Observe();
        var (_, marked, tags) = observed.Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageInstrument).Subject;
        marked.Should().Be(1);
        tags.Should().Contain("stage", "off").And.Contain("direction", state.Direction).And.Contain("held", "none");
        tags.Keys.Should().BeEquivalentTo(GroupTag, "stage", "direction", "held");
        observed.Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageDurableInstrument).Which.Value.Should().Be(state.Durable ? 1 : 0);
        var age = observed.Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageAgeInstrument).Subject.Value;
        age.Should().Be((kit.Kit.Time.GetUtcNow() - Entered(state)).TotalSeconds).And.BeGreaterThanOrEqualTo(30);
    }

    [Theory]
    [InlineData(false, "operator")]
    [InlineData(true, "automatic")]
    public async Task A_held_group_reports_who_holds_it(bool automatic, string held)
    {
        var kind = automatic ? HoldKind.Automatic : HoldKind.Operator;
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        (await kit.Kit.Store.SetHoldAsync(kit.Group, kind, "paused for the test")).Should().BeTrue();

        await kit.StepAsync();

        reader.Observe().Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageInstrument).Which.Tags.Should().Contain("held", held);
    }

    [Fact]
    public async Task The_leader_records_the_time_the_group_spent_in_a_stage_once_it_sees_the_stage_end()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        using var reader = new ProgressReader(GroupTag, kit.Group);
        var off = await kit.PrepareAsync();
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(5));

        var preparing = await kit.StepUntilAsync(KeyMoveStates.Preparing);
        await kit.StepAsync();

        var (_, spent, tags) = reader.Measured.Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageDurationInstrument).Subject;
        spent.Should().Be((Entered(preparing) - Entered(off)).TotalSeconds).And.BeGreaterThanOrEqualTo(5);
        tags.Should().Contain("stage", "off").And.Contain("direction", off.Direction);
        tags.Keys.Should().BeEquivalentTo(GroupTag, "stage", "direction");
    }

    [Fact]
    public async Task The_leader_reads_the_dry_run_totals_once_and_again_after_it_regains_the_lease()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        var dry = kit.Kit.Names.DryRun(kit.Group);
        await kit.Kit.Db.HashSetAsync(dry, [new("a:movable", 7), new("b:movable", 2), new("@unowned:movable", 5), new("scanned", 20)]);

        await kit.StepAsync();
        var first = Totals(reader.Observe());
        await kit.Kit.Db.HashSetAsync(dry, "a:movable", 9);
        await kit.StepAsync();
        var kept = Totals(reader.Observe());
        kit.HoldsLease = false;
        await kit.StepAsync();
        var lost = Totals(reader.Observe());
        kit.HoldsLease = true;
        await kit.StepAsync();
        var regained = Totals(reader.Observe());

        first.Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 7, ["b"] = 2 });
        kept.Should().BeEquivalentTo(first);
        lost.Should().BeEmpty();
        regained.Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 9, ["b"] = 2 });
    }

    [Fact]
    public async Task The_totals_count_the_duplicates_a_tolerated_start_copies_with_the_movable_keys()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.Kit.Db.HashSetAsync(kit.Kit.Names.DryRun(kit.Group), [new("a:movable", 7), new("a:duplicate", 3), new("b:duplicate", 2), new("@unowned:duplicate", 5), new("b:short_ttl", 4)]);

        await kit.StepAsync();

        Totals(reader.Observe()).Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 10, ["b"] = 2 });
    }

    [Fact]
    public async Task The_leader_reads_the_totals_of_the_direction_the_group_moves_in_again_when_it_changes()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.Kit.Db.HashSetAsync(kit.Kit.Names.DryRun(kit.Group), "a:movable", 7);
        await kit.Kit.Db.HashSetAsync(kit.Kit.Names.DryRun(kit.Group, MoverPasses.Reverse), "a:movable", 3);

        await kit.StepAsync();
        var forward = Totals(reader.Observe());
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.Direction, MoverPasses.Reverse);
        await kit.Driver.StepAsync(kit.Group, CancellationToken.None);
        var reverse = Totals(reader.Observe());

        forward.Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 7 });
        reverse.Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 3 });
    }

    [Fact]
    public async Task A_failed_state_read_keeps_the_gauges_and_the_totals_already_read()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        var dry = kit.Kit.Names.DryRun(kit.Group);
        await kit.Kit.Db.HashSetAsync(dry, "a:movable", 7);
        var failing = false;
        var database = InterceptingProxy.Wrap(kit.Kit.Db, (method, _) => failing && method.Name == nameof(IDatabase.HashGetAllAsync)
            ? Task.FromException<HashEntry[]>(new RedisException("The state server is down."))
            : InterceptingProxy.Proceed);
        var journal = new ContractJournal((kit.Kit.Db, kit.Kit.Scripts, kit.Kit.Names), (kit.Kit.Db, kit.Kit.Scripts, kit.Kit.Names));
        var driver = kit.CreateDriver(store: new StateStore(database, kit.Kit.Names, kit.Kit.Scripts, kit.Kit.Sampler, kit.Kit.Time, journal));

        await driver.StepAsync(kit.Group, CancellationToken.None);
        failing = true;
        await driver.StepAsync(kit.Group, CancellationToken.None);
        var unavailable = reader.Observe();
        failing = false;
        await kit.Kit.Db.HashSetAsync(dry, "a:movable", 9);
        await driver.StepAsync(kit.Group, CancellationToken.None);
        var back = reader.Observe();

        unavailable.Select(m => m.Name).Should().Contain([KeyMoveTelemetry.StageInstrument, KeyMoveTelemetry.StageAgeInstrument]);
        Totals(unavailable).Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 7 });
        Totals(back).Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 7 }, "the totals are read once per lease, and a failed state read does not end it");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_that_comes_back_after_its_gauges_were_dropped_reads_its_totals_again(bool removed)
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.Kit.Db.HashSetAsync(kit.Kit.Names.DryRun(kit.Group), "a:movable", 7);
        await kit.StepAsync();
        var stored = await kit.Kit.Db.HashGetAllAsync(kit.Kit.StateKey);
        var state = await kit.StateAsync();
        if (removed)
        {
            await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);
        }
        else
        {
            await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new(StateFields.State, KeyMoveStates.Done), new(StateFields.Swept, state.Id)]);
        }

        await kit.StepAsync();
        var dropped = Totals(reader.Observe());
        await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, stored);
        await kit.StepAsync();

        dropped.Should().BeEmpty();
        Totals(reader.Observe()).Should().BeEquivalentTo(new Dictionary<string, double> { ["a"] = 7 });
    }

    [Fact]
    public async Task A_stage_change_while_the_lease_is_lost_records_no_duration()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.StepAsync();
        kit.HoldsLease = false;
        await kit.StepAsync();
        var later = kit.Kit.Time.GetUtcNow().AddSeconds(10).ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new(StateFields.State, KeyMoveStates.Preparing), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.Updated, later)]);
        kit.HoldsLease = true;
        await kit.Driver.StepAsync(kit.Group, CancellationToken.None);

        reader.Measured.Should().NotContain(m => m.Name == KeyMoveTelemetry.StageDurationInstrument, "this node did not see the group leave its stage");
        reader.Observe().Should().ContainSingle(m => m.Name == KeyMoveTelemetry.StageInstrument).Which.Tags.Should().Contain("stage", "preparing");
    }

    [Fact]
    public async Task A_lost_lease_drops_what_only_the_leader_reports()
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.Kit.Db.HashSetAsync(kit.Kit.Names.DryRun(kit.Group), "a:movable", 7);
        await kit.StepAsync();
        reader.Observe().Select(m => m.Name).Should().Contain([KeyMoveTelemetry.StageInstrument, KeyMoveTelemetry.StageAgeInstrument, KeyMoveTelemetry.KeysTotalInstrument]);

        kit.HoldsLease = false;
        await kit.StepAsync();

        reader.Observe().Should().NotContain(m => LeaderInstruments.Contains(m.Name));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_removed_or_finished_group_drops_every_progress_gauge(bool removed)
    {
        await using var kit = await OffAsync();
        using var reader = new ProgressReader(GroupTag, kit.Group);
        await kit.StepAsync();
        KeyMoveTelemetry.RecordKeysLeft(kit.Group, "u1", new Dictionary<string, long> { ["a"] = 3 });
        reader.Observe().Select(m => m.Name).Should().Contain([KeyMoveTelemetry.StageInstrument, KeyMoveTelemetry.KeysLeftInstrument]);
        var state = await kit.StateAsync();
        if (removed)
        {
            await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);
        }
        else
        {
            await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new(StateFields.State, KeyMoveStates.Done), new(StateFields.Swept, state.Id)]);
        }

        await kit.StepAsync();

        reader.Observe().Should().NotContain(m => LeaderInstruments.Contains(m.Name));
    }

    private static DateTimeOffset Entered(StateRecord state) =>
        DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(state.Field(StateFields.Updated), NumberStyles.None, CultureInfo.InvariantCulture));

    private static Dictionary<string, double> Totals(IEnumerable<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> observed) =>
        observed.Where(m => m.Name == KeyMoveTelemetry.KeysTotalInstrument).ToDictionary(m => m.Tags["cache"]!, m => m.Value);

    // A group with a current dry run that stays at off, since one node's advert is stale.
    private async Task<DriverKit> OffAsync()
    {
        var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[1].Age = kit.Options.AdvertFresh + TimeSpan.FromTicks(1);
        return kit;
    }
}
