using StackExchange.Redis;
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
    public async Task A_tolerated_key_that_changes_owner_between_the_start_and_the_purge_survives_and_holds_the_move()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3 });
        var deadline = host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));
        await host.SeedAsync("both", [2], deadline);
        await host.SeedStandardAsync("both", [1], deadline);
        await host.SeedStandardAsync("standard-only", [4], deadline);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        host.Alerts.Should().ContainSingle(a => a.Code == StartGates.StandardTolerated);

        // Another writer takes the name over: a hash now holds live data where the start counted a string.
        var taken = host.Standard("standard-only");
        await host.Db.KeyDeleteAsync(taken).WaitAsync(Ct);
        await host.Db.HashSetAsync(taken, "field", "live").WaitAsync(Ct);
        await host.Db.KeyExpireAsync(taken, TimeSpan.FromMinutes(5)).WaitAsync(Ct);
        await host.AdvanceAsync("S2");
        for (var pass = 0; pass < 4; pass++)
        {
            await host.StepAsync();
        }

        (await host.StateAsync()).State.Should().Be("S2", "the purge left a key it was not sure of, so the move does not go on to copy over it");
        (await host.Db.KeyTypeAsync(taken).WaitAsync(Ct)).Should().Be(RedisType.Hash);
        (await host.Db.HashGetAsync(taken, "field").WaitAsync(Ct)).ToString().Should().Be("live");
        (await host.Db.KeyExistsAsync(host.Standard("both")).WaitAsync(Ct)).Should().BeFalse("a key that still passes is purged");
        host.Alerts.Should().Contain(a => a.Code == "standard_key_unsafe" && a.Detail.Contains("hash", StringComparison.Ordinal));

        await host.Db.KeyDeleteAsync(taken).WaitAsync(Ct);
        await host.AdvanceAsync("S3");
        await host.AssertValueAsync("both", [2]);
    }

    [Fact]
    public async Task A_tolerated_key_a_writer_stores_again_without_a_TTL_after_the_start_survives_and_holds_the_move()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3 });
        var deadline = host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));
        await host.SeedAsync("both", [2], deadline);
        await host.SeedStandardAsync("both", [1], deadline);
        await host.SeedStandardAsync("standard-only", [4], deadline);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");

        // The value is the same kind of value under the same name, so only its missing TTL tells it from the key the start accepted.
        var live = host.Standard("standard-only");
        await host.Db.StringSetAsync(live, "live").WaitAsync(Ct);
        await host.AdvanceAsync("S2");
        for (var pass = 0; pass < 4; pass++)
        {
            await host.StepAsync();
        }

        var held = await host.StateAsync();
        held.State.Should().Be("S2");
        held.Field(StateFields.StandardRules).Should().Be("2:1", "the rules of the start are still in the state two transitions later");
        (await host.Db.StringGetAsync(live).WaitAsync(Ct)).ToString().Should().Be("live");
        (await host.Db.KeyExistsAsync(host.Standard("both")).WaitAsync(Ct)).Should().BeFalse("a key that still passes is purged");
        host.Alerts.Should().Contain(a => a.Code == "standard_key_unsafe" && a.Detail.EndsWith("has no TTL", StringComparison.Ordinal));

        await host.Db.KeyDeleteAsync(live).WaitAsync(Ct);
        await host.AdvanceAsync("S3");
        await host.AssertValueAsync("both", [2]);
    }

    [Fact]
    public async Task A_standard_key_that_appears_after_the_start_holds_the_move_and_the_purge_deletes_none()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, leftovers: new KeyMoveLeftoverSettings { MaxStandardKeys = 3 });
        var deadline = host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5));
        await host.SeedAsync("both", [2], deadline);
        await host.SeedStandardAsync("both", [1], deadline);
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        host.Alerts.Should().ContainSingle(a => a.Code == StartGates.StandardTolerated).Which.Detail.Should().Be("standard_keys:1/3,standard_no_ttl:0");

        // One more key than the start counted, well under the cap of the settings: the purge holds to the count, not to the cap.
        await host.SeedStandardAsync("late", [7], deadline);
        await host.AdvanceAsync("S2");
        for (var pass = 0; pass < 4; pass++)
        {
            await host.StepAsync();
        }

        (await host.StateAsync()).State.Should().Be("S2");
        (await host.Db.KeyExistsAsync(host.Standard("both")).WaitAsync(Ct)).Should().BeTrue("a purge that would delete more than the start accepted deletes nothing");
        (await host.Db.KeyExistsAsync(host.Standard("late")).WaitAsync(Ct)).Should().BeTrue();
        host.Alerts.Should().Contain(a => a.Code == "standard_key_unsafe" && a.Detail.StartsWith("more than 1 standard keys", StringComparison.Ordinal));

        await host.Db.KeyDeleteAsync(host.Standard("late")).WaitAsync(Ct);
        await host.AdvanceAsync("S3");
        (await host.StandardKeysAsync()).Should().BeEmpty();
        await host.AssertValueAsync("both", [2]);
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
