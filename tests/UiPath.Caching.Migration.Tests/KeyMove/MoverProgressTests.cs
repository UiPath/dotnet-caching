using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The keys a unit's full pass found and did not move, per cache, on the keys-left gauge while its runner runs.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverProgressTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_full_pass_leaves_the_keys_it_could_not_move_on_the_gauge_and_a_stopped_runner_drops_it()
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        using var reader = new ProgressReader("group", kit.Kit.Group);
        await kit.SeedAsync("k0", "k1", "k2");
        var refusing = new CountingTarget(kit.Target) { Before = (key, _) => Task.FromResult<MoveResult?>(key == "k1" ? MoveResult.Skip("refused") : null) };
        var host = kit.Host(wrap: _ => refusing);
        IReadOnlyDictionary<string, double> left;

        host.Start();
        try
        {
            await kit.WaitPassAttemptAsync(host);
            left = Left(reader.Observe());
        }
        finally
        {
            await host.StopAsync();
        }

        var stopped = Left(reader.Observe());

        refusing.TotalMoved.Should().Be(2);
        left.Should().BeEquivalentTo(new Dictionary<string, double> { [kit.Kit.Cid] = 1 });
        stopped.Should().BeEmpty();
    }

    [Theory]
    [InlineData("lease", false)]
    [InlineData("pace", false)]
    [InlineData("own", true)]
    public async Task A_runner_drops_its_count_once_another_runner_holds_the_unit_or_starts_its_next_pass(string seen, bool kept)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        using var reader = new ProgressReader("group", kit.Kit.Group);
        await kit.SeedAsync("k0", "k1");
        var refusing = new CountingTarget(kit.Target) { Before = (key, _) => Task.FromResult<MoveResult?>(key == "k1" ? MoveResult.Skip("refused") : null) };
        var unit = (await kit.Units.ListAsync(Ct)).Single();
        var runner = new MoverUnitRunner(kit.Kit.Group, unit, MoverKit.MoveId, kit.Kit.Id, _ => Task.FromResult(true), kit.Kit.Plane, kit.Space, new Dictionary<string, IMoveTarget> { [kit.Kit.Cid] = refusing }, string.Empty, MoverKit.Quick, NoLimit.Instance, kit.Kit.Clock, new ThrottledAlerts(null, kit.Kit.Clock, TimeSpan.Zero));
        await runner.RunOnceAsync(kit.Kit.Plane.Data!, Ct);
        var first = Left(reader.Observe());
        var calls = refusing.Total;
        var pace = kit.Kit.Names.UnitPace(kit.Kit.Group, unit.Id, MoverPasses.Forward, MoverKit.MoveId);
        if (seen == "lease")
        {
            (await kit.Kit.Scripts.LeaseAsync(kit.Kit.Names.UnitLease(kit.Kit.Group, unit.Id), "another-runner", 600_000)).Should().Be(MoveScripts.LeaseAcquired);
        }
        else if (seen == "pace")
        {
            await kit.Db.StringSetAsync(pace, "another-runner", TimeSpan.FromHours(2));
        }

        await runner.RunOnceAsync(kit.Kit.Plane.Data!, Ct);
        refusing.Total.Should().Be(calls, "no new pass starts");
        var after = Left(reader.Observe());

        first.Should().BeEquivalentTo(new Dictionary<string, double> { [kit.Kit.Cid] = 1 });
        if (kept)
        {
            after.Should().BeEquivalentTo(first, "the latest pass of the unit is this runner's");
        }
        else
        {
            after.Should().BeEmpty("another runner reports the unit");
        }
    }

    private static Dictionary<string, double> Left(IEnumerable<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> observed) =>
        observed.Where(m => m.Name == KeyMoveTelemetry.KeysLeftInstrument).ToDictionary(m => m.Tags["cache"]!, m => m.Value);
}
