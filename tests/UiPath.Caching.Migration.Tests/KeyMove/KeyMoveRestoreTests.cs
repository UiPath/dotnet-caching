using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Exercises interrupted transitions and rollback with live data in Redis.</summary>
[Collection("RedisIntegration")]
public sealed class KeyMoveRestoreTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S0", "S1", 3)]
    [InlineData("S1", "S2", 3)]
    [InlineData("S2", "S3", 3)]
    public async Task An_interrupted_transition_restores_acknowledged_values_on_L(string committed, string interrupted, int requestedStage) =>
        await RestoreLedgerAsync(committed, interrupted, requestedStage, standard: false);

    [Theory]
    [InlineData("S3", "S4", 4)]
    [InlineData("S4", "S5", 5)]
    public async Task An_interrupted_transition_restores_acknowledged_values_on_N(string committed, string interrupted, int requestedStage) =>
        await RestoreLedgerAsync(committed, interrupted, requestedStage, standard: true);

    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    public async Task A_read_moves_a_standard_value_back_while_reverse_movement_is_pending(string committed)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await DriveToAsync(host, committed);
        await host.StopMoverAsync();
        await EnterReverseAsync(host);
        (await host.StandardKeysAsync()).Should().Equal(host.Standard("kept"));

        await host.AssertValueAsync("kept", [1]);

        await host.ExpectAlertAsync("stage_pending");
        (await host.StandardKeysAsync()).Should().BeEmpty();
        (await host.InPlaceKeysAsync()).Should().Equal(host.InPlace("kept"));
        await host.AssertValueAsync("kept", [1]);
    }

    [Fact]
    public async Task Writes_keep_working_after_the_reverse_barrier()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await DriveToAsync(host, "S3");

        // Without the mover the group stays in copying-back, whatever the leader waits for on the way there.
        await host.StopMoverAsync();
        await EnterReverseAsync(host);
        await host.WriteAsync("kept", [2]);
        await host.AssertValueAsync("kept", [2]);
        (await host.InPlaceKeysAsync()).Should().Equal(host.InPlace("kept"));
    }

    [Fact]
    public async Task The_reverse_mover_returns_untouched_standard_values_to_the_in_place_path()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await DriveToAsync(host, "S4");
        await EnterReverseAsync(host);
        await host.AdvanceAsync("S4", "rev");
        await host.AdvanceAsync("S0", "none");
        await host.AssertValueAsync("kept", [1]);
        (await host.InPlaceKeysAsync()).Should().Equal(host.InPlace("kept"));
        (await host.StandardKeysAsync()).Should().BeEmpty();
    }

    [Fact]
    public async Task Done_data_stays_standard_after_control_repair_and_a_lowered_stage_request()
    {
        EvidenceRun.StrongOnly("the refused abandon needs a cache with data that no origin brings back, and the simple mode refuses the start of such a group.");
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        var ledger = await SeedLedgerAsync(host);
        await DriveToAsync(host, "S5");
        await ApplyWritesAsync(host, ledger, revision: 1, acceptsWrites: true, Ct);
        var done = await host.StateAsync();
        await host.Db.KeyDeleteAsync(host.Names.ControlFor(MovingCacheHost.Group, host.Standard("kept"))).WaitAsync(Ct);

        await host.UpkeepAsync();
        var repaired = await host.StateAsync();
        repaired.State.Should().Be("S5");
        repaired.Durable.Should().BeTrue();
        repaired.Ep.Should().BeGreaterThan(done.Ep);
        await host.SetStageAsync(2);
        await host.ExpectAlertAsync("flag_below_closed");
        await host.ApproveAsync(ApprovalKinds.Abandon);
        await ApplyWritesAsync(host, ledger, revision: 2, acceptsWrites: true, Ct);
        await host.ExpectAlertAsync("abandon_refused");
        await host.AdvanceAsync("S5");
        await AssertLedgerAsync(host, ledger, standard: true);
        await host.SeedAsync("in-place-only", [9]);
        (await host.Cache.GetAsync("in-place-only", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task Close_refuses_in_place_residue_that_grew_after_drain()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await DriveToAsync(host, "S4");
        await host.SeedAsync("late-in-place-value", [9]);
        await host.SetStageAsync(5);

        await host.ExpectAlertAsync("close_pending", detail: $"{KeyMoveGateIds.CloseInventory}:{MovingCacheHost.CacheId}");
        (await host.InPlaceKeysAsync()).Should().Equal(host.InPlace("late-in-place-value"));
        await host.AssertValueAsync("kept", [1]);
        await host.WriteAsync("late-in-place-value", [10]);
        host.ExpireDrainInventory();
        await host.AdvanceAsync("S5");
        await host.AssertValueAsync("late-in-place-value", [10]);
        (await host.InPlaceKeysAsync()).Should().BeEmpty();
    }

    private static async Task<Dictionary<string, List<long>?>> SeedLedgerAsync(MovingCacheHost host)
    {
        var ledger = new Dictionary<string, List<long>?> { ["kept"] = [1] };
        for (var i = 0; i < 4; i++)
        {
            var key = $"writer-{i}";
            List<long> value = [i, 0];
            await host.SeedAsync(key, value);
            ledger.Add(key, value);
        }

        return ledger;
    }

    private static async Task ApplyWritesAsync(
        MovingCacheHost host,
        Dictionary<string, List<long>?> ledger,
        long revision,
        bool acceptsWrites,
        CancellationToken token)
    {
        var writes = ledger.Select(async entry =>
        {
            List<long> value = [entry.Value![0], revision];
            var acknowledged = await host.SetAsync(entry.Key, value, null, token);
            return (entry.Key, Value: value, Acknowledged: acknowledged);
        });
        foreach (var (key, value, acknowledged) in await Task.WhenAll(writes))
        {
            acknowledged.Should().Be(acceptsWrites, $"the write for {key} at revision {revision} must have the expected outcome");
            if (acknowledged)
            {
                ledger[key] = value;
            }
        }
    }

    private static async Task AssertLedgerAsync(MovingCacheHost host, IReadOnlyDictionary<string, List<long>?> ledger, bool standard)
    {
        if (standard)
        {
            await host.AssertStandardLedgerAsync(ledger);
            (await host.InPlaceKeysAsync()).Should().BeEmpty();
        }
        else
        {
            foreach (var (key, value) in ledger)
            {
                var bytes = (byte[]?)(await host.Db.StringGetAsync(host.InPlace(key), CommandFlags.DemandMaster).WaitAsync(Ct));
                InPlaceEnvelope.Read<List<long>>(bytes).Should().Equal(value, $"Redis L must contain the last acknowledged value for {key}");
            }

            (await host.InPlaceKeysAsync()).Should().BeEquivalentTo(ledger.Keys.Select(host.InPlace));
            (await host.StandardKeysAsync()).Should().BeEmpty();
        }

        foreach (var (key, value) in ledger)
        {
            await host.AssertValueAsync(key, value);
        }
    }

    private static async Task EnterReverseAsync(MovingCacheHost host)
    {
        await host.SetStageAsync(2);
        await host.AdvanceAsync("S1", "rev");
        await host.AdvanceAsync("S3", "rev");
    }

    private static async Task DriveToAsync(MovingCacheHost host, string stage)
    {
        await host.SeedAsync("kept", [1]);
        if (stage == "S0")
        {
            return;
        }

        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        if (stage == "S1")
        {
            return;
        }

        await host.AdvanceAsync("S2");
        if (stage == "S2")
        {
            return;
        }

        await host.AdvanceAsync("S3");
        await host.StartMoverAsync();
        await host.WaitForMoverPassAsync();
        (await host.Db.KeyExistsAsync(host.Standard("kept")).WaitAsync(Ct)).Should().BeTrue();
        (await host.Db.KeyExistsAsync(host.InPlace("kept")).WaitAsync(Ct)).Should().BeFalse();
        if (stage == "S3")
        {
            await host.WaitForMoverPassAsync();
            return;
        }

        await host.SetStageAsync(4);
        await host.AdvanceAsync("S4");
        if (stage == "S4")
        {
            return;
        }

        await host.SetStageAsync(5);
        await host.AdvanceAsync("S5");
    }

    private async Task RestoreLedgerAsync(string committed, string interrupted, int requestedStage, bool standard)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        var ledger = await SeedLedgerAsync(host);
        await DriveToAsync(host, committed);
        if (standard)
        {
            await host.StopMoverAsync();
        }

        if (committed == "S0")
        {
            await host.PrepareMoveAsync();
        }

        var before = await host.StateAsync();
        var acceptsWrites = committed != "S2";
        await ApplyWritesAsync(host, ledger, revision: 1, acceptsWrites, Ct);
        if (interrupted == "S5")
        {
        }

        (await host.InterruptTransitionAsync(interrupted, requestedStage)).Should().Be(TransitionOutcome.BarrierStuck);
        var pending = await host.StateAsync();
        pending.State.Should().Be(interrupted);
        pending.Durable.Should().BeFalse();

        await host.WaitForPendingRulesAsync(pending.Id);
        foreach (var (key, value) in ledger)
        {
            await host.AssertValueAsync(key, value);
        }

        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var writes = ApplyWritesAsync(host, ledger, revision: 2, acceptsWrites, stop.Token);
        try
        {
            await host.SetStageAsync(requestedStage - 1);
            var step = await host.StepAsync();
            step!.Plan.Kind.Should().Be(StepKind.Abandon);
            step.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
            var restored = await host.AdvanceAsync(committed, before.Direction);
            restored.Ep.Should().BeGreaterThan(pending.Ep);
            restored.Id.Should().NotBe(before.Id);
            restored.NPop.Should().Be(before.NPop);
            await writes.WaitAsync(Ct);

            await AssertLedgerAsync(host, ledger, standard);
            if (committed is "S1" or "S2")
            {
                await host.AdvanceAsync("S0", "none");
                await AssertLedgerAsync(host, ledger, standard);
            }

            await ApplyWritesAsync(host, ledger, revision: 3, acceptsWrites: true, Ct);
            await AssertLedgerAsync(host, ledger, standard);
        }
        finally
        {
            await Task.WhenAll(stop.CancelAsync(), writes).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}
