using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A cursor is resumed only under a server whose run id was verified; without one the unit waits.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MoverCursorTests(RedisFixture fixture)
{
    private static readonly MoverOptions Options = MoverKit.Quick with { MinScanInterval = TimeSpan.Zero };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(InfoFault.Denied)]
    [InlineData(InfoFault.Refused)]
    public async Task A_replica_that_refuses_the_read_of_its_run_id_leaves_the_pass_to_the_primary_and_it_still_copies(InfoFault refusal)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 12).Select(i => $"k{i}").ToArray();
        await kit.SeedAsync(keys);
        ScanRecordingServer? replicaScans = null;
        ScanRecordingServer? primaryScans = null;
        var units = new ProxyUnits(kit.Units, u => u with
        {
            Primary = ScanRecordingServer.Over(u.Primary, out primaryScans),
            Replica = ScanRecordingServer.Over(u.Primary, out replicaScans),
        });
        await units.ListAsync(Ct);
        replicaScans!.Info = refusal;
        var host = kit.Host(Options, units: units);
        host.Start();
        try
        {
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        replicaScans.Cursors.Should().BeEmpty("the replica cannot be told from its restart, so no cursor of it is made");
        primaryScans!.Cursors.Should().NotBeEmpty().And.StartWith("0");
        foreach (var key in keys)
        {
            (await kit.Kit.GetAsync(kit.Kit.N(key))).Should().Be("v-" + key);
        }
    }

    [Theory]
    [InlineData(InfoFault.Fail)]
    [InlineData(InfoFault.NoRunId)]
    public async Task A_stored_cursor_is_never_resumed_while_the_run_id_of_the_server_cannot_be_verified(InfoFault fault)
    {
        await using var kit = await MoverKit.CreateAsync(fixture);
        var keys = Enumerable.Range(0, 12).Select(i => $"k{i}").ToArray();
        await kit.SeedAsync(keys);
        ScanRecordingServer? scans = null;
        var units = new ProxyUnits(kit.Units, u => u with { Primary = ScanRecordingServer.Over(u.Primary, out scans) });
        var unit = (await units.ListAsync(Ct)).Single();
        scans!.Info = fault;

        // What a run left behind while the server named no run id: a position bound to the endpoint alone, which every later process of the server matches.
        var patterns = MoveScan.HashOf(MoveScan.For(kit.Space, kit.Kit.Group));
        var cursorKey = kit.Kit.Names.UnitCursor(kit.Kit.Group, unit.Id, "fwd", MoverKit.MoveId);
        var stored = new ScanCursor(0, "3", kit.Kit.Id, unit.Primary.EndPoint + "#", patterns, 0);
        await kit.Db.StringSetAsync(cursorKey, stored.Text);
        var host = kit.Host(Options, units: units);
        host.Start();
        try
        {
            var nextPass = await kit.Kit.Time.NextTimerAsync(Ct);
            kit.Kit.Plane.Alerts.Should().Contain(a => a.Code == "mover_unit_unverified");
            scans.Cursors.Should().BeEmpty("no SCAN is sent with a position of a server that cannot be told from its restart");
            ((string?)await kit.Db.StringGetAsync(cursorKey)).Should().Be(stored.Text);
            (await kit.PassedAsync()).Should().BeFalse();

            // The run id comes back: the position of an unverified run is not resumed either, and the pass starts from zero.
            scans.Info = InfoFault.None;
            kit.Kit.Time.Advance(nextPass);
            await kit.WaitForPassAsync(host);
        }
        finally
        {
            await host.StopAsync();
        }

        scans.Cursors[0].Should().Be("0");
        foreach (var key in keys)
        {
            (await kit.Kit.GetAsync(kit.Kit.N(key))).Should().Be("v-" + key);
        }
    }
}
