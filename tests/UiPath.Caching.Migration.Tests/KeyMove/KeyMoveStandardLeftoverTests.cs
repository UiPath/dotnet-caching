using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A start that tolerates standard keys a deploy in the library path left behind, over real Redis: the keys never win over a fresher in-place value.</summary>
[Collection("RedisIntegration")]
public sealed class KeyMoveStandardLeftoverTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_tolerated_standard_key_never_wins_over_a_fresher_in_place_value_through_the_move_to_done()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3 });
        var deadline = host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));
        await host.SeedAsync("both", [2], deadline);
        await host.SeedAsync("in-place-only", [3], deadline);
        await host.SeedStandardAsync("both", [1], deadline);
        await host.SeedStandardAsync("standard-only", [4], deadline);
        await host.AssertValueAsync("both", [2]);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);

        await host.AdvanceAsync("S1");

        host.Alerts.Should().ContainSingle(a => a.Code == StartGates.StandardTolerated).Which.Detail.Should().Be("standard_keys:2/3,standard_no_ttl:0");
        await host.AdvanceAsync("S2");
        await host.AdvanceAsync("S3");
        (await host.StandardKeysAsync()).Should().BeEmpty("the move owns the standard side before it copies, so no leftover is left to win");
        await host.AssertValueAsync("both", [2]);
        await host.StartMoverAsync();
        await host.WaitForMoverPassAsync();
        await host.SetStageAsync(4);
        await host.AdvanceAsync("S4");
        await host.SetStageAsync(5);
        await host.AdvanceAsync("S5");

        await host.AssertValueAsync("both", [2]);
        await host.AssertValueAsync("in-place-only", [3]);
        await host.AssertValueAsync("standard-only", null);
        await host.AssertStandardLedgerAsync(new Dictionary<string, List<long>?> { ["both"] = [2], ["in-place-only"] = [3] });
        (await host.InPlaceKeysAsync()).Should().BeEmpty();
    }

    [Fact]
    public async Task A_standard_key_with_no_TTL_refuses_the_start_while_expiry_is_required()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3 });
        await host.SeedAsync("both", [2]);
        await host.Db.StringSetAsync(host.Standard("both"), "[1]").WaitAsync(Ct);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);

        await host.ExpectAlertAsync("start_blocked", detail: $"{KeyMoveGateIds.StartStandardEmpty}:standard_keys:1/3,standard_no_ttl:1");

        (await host.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task A_standard_key_with_no_TTL_never_wins_either_when_the_operator_accepts_it()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3, RequireExpiry = false });
        await host.SeedAsync("both", [2]);
        await host.Db.StringSetAsync(host.Standard("both"), "[1]").WaitAsync(Ct);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);

        await host.AdvanceAsync("S1");
        await host.AdvanceAsync("S2");
        await host.AdvanceAsync("S3");

        host.Alerts.Should().ContainSingle(a => a.Code == StartGates.StandardTolerated).Which.Detail.Should().Be("standard_keys:1/3,standard_no_ttl:1");
        await host.AssertValueAsync("both", [2]);
    }

    [Fact]
    public async Task One_key_above_the_cap_refuses_the_start_and_names_no_key()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 1, LogKeyNames = true });
        var deadline = host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));
        await host.SeedAsync("one", [1], deadline);
        await host.SeedStandardAsync("one", [9], deadline);
        await host.SeedStandardAsync("two", [9], deadline);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);

        await host.ExpectAlertAsync("start_blocked", detail: $"{KeyMoveGateIds.StartStandardEmpty}:standard_keys:2/1,standard_no_ttl:0");
    }
}
