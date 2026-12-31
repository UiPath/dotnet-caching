using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The operator commands that store a consent or a hold: Init, Approve, Hold, Resume and Abandon.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageCommandsTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task Init_creates_the_S0_state_refreshes_the_set_of_an_S0_state_and_is_refused_in_S1()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);

        var created = await commands.InitAsync(kit.Group, ["a"], CancellationToken.None);
        var refreshed = await commands.InitAsync(kit.Group, ["a", "b"], CancellationToken.None);

        created.Code.Should().Be(MoveScripts.StateCreated);
        refreshed.Code.Should().Be(MoveScripts.StateRefreshed);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.CacheIds.Should().Equal("a", "b");

        var s0 = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(s0), StateKit.TargetFrom(s0, "S1", "fwd", 0), null, CancellationToken.None);
        (await commands.InitAsync(kit.Group, ["a"], CancellationToken.None)).Code.Should().Be(MoveScripts.StateNotInitial);
    }

    [Theory]
    [InlineData("go on without a replica")]
    [InlineData(" ")]
    public async Task The_command_needs_its_exact_text(string confirm)
    {
        await using var run = await UnconfirmedRunAsync(fixture);

        var act = () => run.AcceptAsync(confirm);

        await act.Should().ThrowAsync<ArgumentException>();
        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().BeEmpty();
    }

    [Theory]
    [InlineData("Dst", "Src", "dst")]
    [InlineData("Src", "Dst", "src")]
    public async Task The_command_lowers_the_side_and_names_the_operator(string lowered, string kept, string label)
    {
        await using var run = await UnconfirmedRunAsync(fixture);

        (await run.AcceptAsync(side: Enum.Parse<RecordSide>(lowered))).Should().BeTrue();

        (await run.ModeAsync(Enum.Parse<RecordSide>(lowered))).Should().Be("unconfirmed");
        (await run.ModeAsync(Enum.Parse<RecordSide>(kept))).Should().Be("confirmed");
        run.Alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new KeyMoveAlert(
            run.Group, "replica_unconfirmed", label + ": operator alice let the move go on without a replica's confirmation, a failover can lose its last writes"));
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    public async Task The_command_needs_an_operator(string operatorId)
    {
        await using var run = await UnconfirmedRunAsync(fixture);

        var act = () => run.AcceptAsync(operatorId: operatorId);

        await act.Should().ThrowAsync<ArgumentException>();
        (await run.ModeAsync()).Should().Be("confirmed");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Commands_for_both_sides_at_once_keep_both_approvals_lowered(bool useScripts)
    {
        await using var run = await UnconfirmedRunAsync(fixture, useScripts);
        await run.ApproveConfirmedAsync();
        var other = false;
        run.AfterClaimRead = async () =>
        {
            run.AfterClaimRead = null;
            other = await run.AcceptAsync(side: RecordSide.Src);
        };

        (await run.AcceptAsync()).Should().BeTrue();

        other.Should().BeTrue();
        (await run.ApprovedAsync()).Should().EndWith($":{ReplicaMode.Unconfirmed}:{ReplicaMode.Unconfirmed}");
        (await run.ModeAsync(RecordSide.Src)).Should().Be("unconfirmed");
        (await run.ModeAsync()).Should().Be("unconfirmed");
    }

    [Fact]
    public async Task A_command_for_a_side_that_is_unconfirmed_already_is_refused_once_the_claim_changed()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        await run.PlantModeAsync("unconfirmed");
        run.AfterClaimRead = () => run.PlantClaimAsync("open", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");

        (await run.AcceptAsync()).Should().BeFalse();
        run.Alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_marker_set_after_the_read_keeps_the_approved_mode()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        var approved = await run.ApproveConfirmedAsync();
        run.AfterClaimRead = run.SetMarkerAsync;

        (await run.AcceptAsync()).Should().BeTrue();

        (await run.ApprovedAsync()).Should().Be(approved);
        (await run.ModeAsync()).Should().Be("unconfirmed");
        run.Alerts.Should().ContainSingle().Which.Code.Should().Be("replica_unconfirmed");
    }

    [Fact]
    public async Task An_approval_that_is_lowered_alone_names_the_operator()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        var approved = await run.ApproveConfirmedAsync();
        await run.PlantModeAsync("unconfirmed");

        (await run.AcceptAsync()).Should().BeTrue();

        (await run.ApprovedAsync()).Should().NotBe(approved).And.EndWith(":Confirmed:Unconfirmed");
        run.Alerts.Should().ContainSingle().Which.Code.Should().Be("replica_unconfirmed");
    }

    [Fact]
    public async Task A_lowered_approval_names_the_operator_when_the_mode_cannot_be_stored()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        await run.ApproveConfirmedAsync();
        run.AfterClaimRead = () => run.PlantClaimAsync("open", new string('b', 32));

        (await run.AcceptAsync()).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().ContainSingle().Which.Code.Should().Be("replica_unconfirmed");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_that_finished_its_move_does_not_refuse_the_command(bool swept)
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("plain"));
        var other = "g" + Guid.NewGuid().ToString("N")[..12];
        (await run.Kit.Store.InitAsync(other, ["kept"], CancellationToken.None)).Code.Should().Be(MoveScripts.StateCreated);
        var id = (await run.Kit.Store.ReadAsync(other, CancellationToken.None))!.Id;
        await run.Kit.Db.HashSetAsync(run.Kit.Names.State(other), [new HashEntry(StateFields.State, KeyMoveStates.Done), new HashEntry(StateFields.Swept, swept ? id : string.Empty)]);
        run.OtherGroup = other;

        (await run.AcceptAsync()).Should().Be(swept);

        (await run.ModeAsync()).Should().Be(swept ? "unconfirmed" : "confirmed");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_field_write_refuses_a_state_whose_commit_began(bool useScripts)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts);
        var s0 = await kit.InitAsync("a");

        Task<long> WriteAsync(string value) => kit.Scripts.FieldsAsync(kit.StateKey, s0.Id, [("x", value)], [], uncommittedAt: (StateFields.Id, s0.Id));

        (await WriteAsync("1")).Should().Be(MoveScripts.Written);
        (await kit.Scripts.FieldsAsync(kit.StateKey, s0.Id, [("x", "0")], [], uncommittedAt: ("x", "stale"))).Should().Be(MoveScripts.FieldChanged);
        await kit.Db.HashSetAsync(kit.StateKey, StateFields.CommitBegun, "another");
        (await WriteAsync("2")).Should().Be(MoveScripts.Written, "the marker of an earlier id says nothing");
        await kit.Db.HashSetAsync(kit.StateKey, StateFields.CommitBegun, s0.Id);
        (await WriteAsync("3")).Should().Be(MoveScripts.CommitAlreadyBegun);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Field("x").Should().Be("2");
    }

    [Theory]
    [InlineData("x", MoveScripts.FieldChanged)]
    [InlineData(StateFields.CommitBegun, MoveScripts.CommitAlreadyBegun)]
    public async Task The_field_write_without_scripts_refuses_a_change_made_after_its_read(string changed, long refused)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: false);
        var s0 = await kit.InitAsync("a");
        await kit.Db.HashSetAsync(kit.StateKey, "x", "1");
        var written = changed == "x" ? "2" : s0.Id;
        var database = ReplicaModesTests.BeforeEveryExec(kit.Db, () => kit.Db.HashSetAsync(kit.StateKey, changed, written));
        var scripts = new MoveScripts(database, false, fixture.ServerVersion);

        (await scripts.FieldsAsync(kit.StateKey, s0.Id, [("x", "3")], [], uncommittedAt: ("x", "1"))).Should().Be(refused);

        (await kit.Db.HashGetAsync(kit.StateKey, "x")).ToString().Should().Be(changed == "x" ? "2" : "1");
    }

    [Fact]
    public async Task The_command_is_refused_while_the_move_has_a_cache_this_node_does_not_register()
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("plain"));
        var approved = await run.ApproveConfirmedAsync();
        await run.Kit.Db.HashSetAsync(run.Kit.StateKey, StateFields.Caches, StateRecord.EncodeCaches(["a", "missed"]));

        (await run.AcceptAsync()).Should().BeFalse();

        run.Alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new KeyMoveAlert(run.Group, "replica_unconfirmed_refused", "missed"));
        (await run.ApprovedAsync()).Should().Be(approved);
        (await run.ModeAsync()).Should().Be("confirmed");
    }

    [Theory]
    [InlineData(StateFields.Id)]
    [InlineData(StateFields.Claim)]
    public async Task A_retry_of_the_command_does_not_lower_a_move_that_started_since(string changed)
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        var approved = await run.ApproveConfirmedAsync();
        var id = approved.Split(':')[0];
        var other = changed == StateFields.Id ? "another" : id;
        var newer = StateRecord.FormatApprovedModes(other, ReplicaMode.Confirmed, ReplicaMode.Confirmed);

        // The first write finds the field changed, and the state read again is of another move.
        run.AfterClaimRead = () => run.Kit.Db.HashSetAsync(run.Kit.StateKey, StateFields.ApprovedReplicaModes, $"{id}:Unconfirmed:Confirmed");
        run.AfterFirstScript = () => run.Kit.Db.HashSetAsync(
            run.Kit.StateKey,
            [
                new(changed, changed == StateFields.Id ? other : "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
                new(StateFields.ApprovedReplicaModes, newer),
            ]);

        (await run.AcceptAsync()).Should().BeFalse();

        (await run.ApprovedAsync()).Should().Be(newer);
        (await run.ModeAsync()).Should().Be("confirmed");
    }

    [Fact]
    public async Task The_command_leaves_an_unconfirmed_side_as_it_is()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        await run.PlantModeAsync("unconfirmed");

        (await run.AcceptAsync()).Should().BeTrue();

        (await run.ModeAsync()).Should().Be("unconfirmed");
        run.Alerts.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, false, false, false)]
    [InlineData(false, true, false, false)]
    [InlineData(false, false, false, true)]
    public async Task The_command_is_refused_while_a_moving_group_has_a_cache_that_must_keep_its_data(bool atMostOnce, bool noOrigin, bool acceptRefill, bool durable)
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("kept", atMostOnce, noOrigin, acceptRefill, durable), Cache("plain"));

        (await run.AcceptAsync()).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().ContainSingle().Which.Should().BeEquivalentTo(new KeyMoveAlert(run.Group, "replica_unconfirmed_refused", "kept"));
    }

    [Fact]
    public async Task A_cache_that_accepts_a_refill_does_not_refuse_the_command()
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("refilled", noOrigin: true, acceptRefill: true));

        (await run.AcceptAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_group_at_off_does_not_refuse_the_command()
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("plain"));
        var other = "g" + Guid.NewGuid().ToString("N")[..12];
        (await run.Kit.Store.InitAsync(other, ["kept"], CancellationToken.None)).Code.Should().Be(MoveScripts.StateCreated);
        run.OtherGroup = other;

        (await run.AcceptAsync()).Should().BeTrue();

        (await run.ModeAsync()).Should().Be("unconfirmed");
    }

    [Theory]
    [InlineData("closed")]
    [InlineData("idle")]
    public async Task The_command_does_nothing_without_an_open_move(string status)
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        await run.PlantClaimAsync(status, UnconfirmedRun.Token);

        (await run.AcceptAsync()).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task The_command_changes_nothing_when_the_claim_changed()
    {
        await using var run = await UnconfirmedRunAsync(fixture);
        run.AfterClaimRead = () => run.PlantClaimAsync("open", new string('b', 32));

        (await run.AcceptAsync()).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task Approve_stores_the_consent_with_the_identity_the_operator_and_it_is_void_once_the_state_moves()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);
        var s0 = await kit.InitAsync("a");
        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(s0), StateKit.TargetFrom(s0, "S3", "fwd", 1), null, CancellationToken.None);
        var copying = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse];

        (await commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, confirm, "alice", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        var stored = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        var approval = Approval.ValidFor(stored, ApprovalKinds.ForceReverse)!;
        approval.Should().Match<Approval>(a => a.Operator == "alice" && a.Confirm == confirm && a.Identity == copying.Identity);

        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(stored), StateKit.TargetFrom(stored, "S1", "fwd", 0), null, CancellationToken.None);
        var moved = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        Approval.Of(moved, ApprovalKinds.ForceReverse).Should().NotBeNull("the field is still there");
        Approval.ValidFor(moved, ApprovalKinds.ForceReverse).Should().BeNull("but it covers another identity");
    }

    [Fact]
    public async Task Approve_refuses_an_unknown_kind_a_missing_state_a_wrong_stage_and_the_wrong_override_sentence()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);

        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse];
        (await commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.NoState);
        await kit.InitAsync("a");
        (await commands.ApproveAsync(kit.Group, "invented", "x", "op", CancellationToken.None)).Should().Be(ApproveResult.UnknownKind);
        (await commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None)).Should().Be(ApproveResult.NotApplicable);
        var blank = () => commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, " ", "op", CancellationToken.None);
        await blank.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData("start")]
    [InlineData("start_unsettled")]
    [InlineData("start_no_dry_run")]
    [InlineData("start_memory")]
    [InlineData("control_records_evictable")]
    [InlineData("close")]
    [InlineData("close_force")]
    [InlineData("release")]
    [InlineData("skip_lswept_wait")]
    [InlineData("skip_barrier")]
    [InlineData("retire_markers")]
    public async Task Removed_approvals_are_unknown_at_the_operations_boundary(string kind)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);
        await kit.InitAsync("a");

        (await commands.ApproveAsync(kit.Group, kind, "ok", "op", CancellationToken.None)).Should().Be(ApproveResult.UnknownKind);
    }

    [Theory]
    [InlineData(ApprovalKinds.ForceReverse)]
    [InlineData(ApprovalKinds.Abandon)]
    public async Task An_approval_that_goes_past_a_check_needs_its_exact_text_before_anything_else_is_checked(string kind)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);
        await kit.InitAsync("a");
        var text = ApprovalKinds.ConfirmTexts[kind];

        var loose = () => commands.ApproveAsync(kit.Group, kind, text.ToUpperInvariant(), "op", CancellationToken.None);

        (await loose.Should().ThrowAsync<ArgumentException>()).WithMessage($"*\"{text}\"*");
        (await commands.ApproveAsync(kit.Group, kind, text, "op", CancellationToken.None)).Should().Be(ApproveResult.NotApplicable, "the exact text passes, and S0 has nothing to go past");
    }

    [Fact]
    public async Task Approve_refuses_abandon_on_a_done_instance_move_group_and_stores_nothing()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names, onInstances: group => group == kit.Group);
        var s0 = await kit.InitAsync("a");
        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(s0), StateKit.TargetFrom(s0, "S5", "fwd", 1), null, CancellationToken.None);

        (await commands.AbandonAsync(kit.Group, ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon], "op", CancellationToken.None)).Should().Be(ApproveResult.NotApplicable);

        var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        state.State.Should().Be("S5");
        Approval.Of(state, ApprovalKinds.Abandon).Should().BeNull();
        state.Field(StateFields.ColdStart).Should().BeEmpty();
    }

    [Theory]
    [InlineData("S1", "fwd", true, false, 59, false)]
    [InlineData("S1", "fwd", true, false, 60, true)]
    [InlineData("S1", "fwd", false, false, 4, false)]
    [InlineData("S1", "fwd", false, false, 5, true)]
    [InlineData("S2", "fwd", true, false, 5, false)]
    [InlineData("S2", "fwd", true, true, 5, true)]
    [InlineData("S1", "rev", true, false, 5, false)]
    [InlineData("S1", "rev", true, true, 5, true)]
    [InlineData("S3", "fwd", true, true, 5, false)]
    public async Task The_leader_lowers_a_side_after_a_minute_or_after_five_seconds_while_writes_are_closed(string stage, string direction, bool durable, bool noOrigin, int seconds, bool lowered)
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("c", noOrigin: noOrigin, acceptRefill: noOrigin));
        await run.LeadAsync();
        await run.Kit.Db.HashSetAsync(run.Kit.StateKey, [new(StateFields.State, stage), new(StateFields.Direction, direction), new(StateFields.Durable, durable ? "1" : "0")]);

        (await run.GoOnAsync(TimeSpan.FromSeconds(seconds))).Should().Be(lowered);

        (await run.ModeAsync()).Should().Be(lowered ? "unconfirmed" : "confirmed");
        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        run.Alerts.Select(alert => alert.Code).Should().Equal(lowered ? ["replica_unconfirmed"] : []);
    }

    [Theory]
    [InlineData("durable")]
    [InlineData("at_most_once")]
    [InlineData("no_origin")]
    [InlineData("not_leader")]
    public async Task The_leader_leaves_a_side_that_the_command_would_refuse_and_tells_nothing_more(string why)
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("c", atMostOnce: why == "at_most_once", noOrigin: why == "no_origin", durable: why == "durable"));

        await run.LeadAsync();
        run.Leads = why != "not_leader";

        (await run.GoOnAsync(TimeSpan.FromHours(1))).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        run.Alerts.Should().BeEmpty("the wait itself is told");
    }

    [Fact]
    public async Task The_leader_asks_for_its_lease_after_the_last_read()
    {
        await using var run = await UnconfirmedRunAsync(fixture, Cache("c"));
        await run.LeadAsync();
        run.AfterClaimRead = () =>
        {
            run.Leads = false;
            return Task.CompletedTask;
        };

        (await run.GoOnAsync(TimeSpan.FromHours(1))).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
    }

    // The node still believes that it leads. Another node took the lease before the first write, or between the approval and the mode.
    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task The_leader_lowers_nothing_once_another_node_took_its_lease(bool useScripts, bool afterApproval)
    {
        await using var run = await UnconfirmedRunAsync(fixture, useScripts, Cache("c"));
        await run.LeadAsync();
        var approved = await run.ApproveConfirmedAsync();
        if (afterApproval)
        {
            run.AfterFirstScript = () => run.LeadAsync("another");
        }
        else
        {
            await run.LeadAsync("another");
        }

        (await run.GoOnAsync(TimeSpan.FromHours(1))).Should().BeFalse();

        (await run.ModeAsync()).Should().Be("confirmed");
        if (!afterApproval)
        {
            (await run.ApprovedAsync()).Should().Be(approved);
        }
    }

    // With no approval to lower, the mode is the only write.
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task The_leader_lowers_the_mode_only_under_its_lease_and_the_operator_needs_none(bool useScripts, bool leads)
    {
        await using var run = await UnconfirmedRunAsync(fixture, useScripts, Cache("c"));
        await run.LeadAsync(leads ? UnconfirmedRun.Token : "another");

        (await run.GoOnAsync(TimeSpan.FromHours(1))).Should().Be(leads);

        (await run.ModeAsync()).Should().Be(leads ? "unconfirmed" : "confirmed");
        (await run.AcceptAsync()).Should().BeTrue();
        (await run.ModeAsync()).Should().Be("unconfirmed");
    }

    [Fact]
    public async Task Hold_sets_the_operator_class_and_Resume_clears_both_classes()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);
        (await commands.HoldAsync(kit.Group, "no state yet")).Should().BeFalse();
        await kit.InitAsync("a");

        (await commands.HoldAsync(kit.Group, "pause for the release")).Should().BeTrue();
        await kit.Store.SetHoldAsync(kit.Group, HoldKind.Automatic, "no_km:n2");
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Should().Match<StateRecord>(s => s.HoldOp == "pause for the release" && s.HoldAuto == "no_km:n2");

        (await commands.ResumeAsync(kit.Group, TestContext.Current.CancellationToken)).Resumed.Should().BeTrue();

        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Should().Match<StateRecord>(s => s.HoldOp == string.Empty && s.HoldAuto == string.Empty);
    }

    [Fact]
    public async Task A_consent_written_against_a_state_that_moved_in_the_meantime_is_refused_by_the_script()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var s0 = await kit.InitAsync("a");
        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(s0), StateKit.TargetFrom(s0, "S1", "fwd", 0), null, CancellationToken.None);

        var code = await kit.Scripts.FieldsAsync(kit.StateKey, s0.Id, [("appr:start", "stale")], []);

        code.Should().Be(MoveScripts.IdentityMismatch);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Field("appr:start").Should().BeEmpty();
        (await kit.Scripts.FieldsAsync("no:such:state", "id", [("f", "v")], [])).Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_field_script_sets_and_deletes_fields_the_same_way_with_and_without_scripts(bool useScripts)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts);
        var s0 = await kit.InitAsync("a");

        (await kit.Scripts.FieldsAsync(kit.StateKey, s0.Id, [("x", "1"), ("y", "2")], ["upd"])).Should().Be(MoveScripts.Written);
        var after = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        after.Field("x").Should().Be("1");
        after.Field("y").Should().Be("2");
        after.FieldNames.Should().NotContain("upd");

        (await kit.Scripts.FieldsAsync(kit.StateKey, string.Empty, [], ["x"])).Should().Be(MoveScripts.Written, "no expected id means no id check");
        (await kit.Scripts.FieldsAsync(kit.StateKey, "other", [("z", "3")], [])).Should().Be(MoveScripts.IdentityMismatch);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.FieldNames.Should().Contain("y").And.NotContain("x").And.NotContain("z");
    }

    [Fact]
    public async Task On_a_cluster_a_consent_is_stored_and_read_back_through_the_state_slot()
    {
        await using var kit = await StateKit.ClusterAsync(true);
        var commands = new StageCommands(kit.Store, kit.Scripts, kit.Names);
        var state = await kit.InitAsync("a");
        await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(state), StateKit.TargetFrom(state, "S3", "fwd", 1), new SequenceOptions(WayBack: true), CancellationToken.None);

        (await commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        (await commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();

        var stored = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        Approval.ValidFor(stored, ApprovalKinds.ForceReverse).Should().NotBeNull();
        stored.HoldOp.Should().Be("pause");
    }

    private static KeyMoveCache Cache(string name, bool atMostOnce = false, bool noOrigin = false, bool acceptRefill = false, bool durable = false) =>
        new(name, string.Empty, noOrigin, atMostOnce, acceptRefill, null, "l:*", k => k, k => k, "n:*", k => k, k => k) { Durable = durable };

    // A group in the middle of a move whose claim is open, with both sides stored as confirmed.
    private static Task<UnconfirmedRun> UnconfirmedRunAsync(RedisContainerFixture fixture, params KeyMoveCache[] caches) =>
        UnconfirmedRunAsync(fixture, useScripts: true, caches);

    private static async Task<UnconfirmedRun> UnconfirmedRunAsync(RedisContainerFixture fixture, bool useScripts, params KeyMoveCache[] caches)
    {
        var run = new UnconfirmedRun(await StateKit.StandaloneAsync(fixture, useScripts), caches);
        var s0 = await run.Kit.InitAsync("a");
        await run.Kit.Sequence.RunAsync(run.Group, StateKit.Expecting(s0), StateKit.TargetFrom(s0, "S1", "fwd", 0), null, CancellationToken.None);
        await run.Kit.Db.HashSetAsync(run.Kit.StateKey, StateFields.Claim, UnconfirmedRun.Token);
        await run.PlantClaimAsync("open", UnconfirmedRun.Token);
        await run.PlantModeAsync("confirmed", RecordSide.Src);
        await run.PlantModeAsync("confirmed");
        return run;
    }

    private sealed class UnconfirmedRun(StateKit kit, KeyMoveCache[] caches) : IAsyncDisposable
    {
        public const string Token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

        private readonly string _app = "app" + kit.Group;

        public StateKit Kit { get; } = kit;

        public string Group => Kit.Group;

        public string? OtherGroup { get; set; }

        // Whether the lease of the node counts for the leader's own lowering.
        public bool Leads { get; set; } = true;

        public Func<Task>? AfterClaimRead { get; set; }

        // Runs after the first script of the command's own writes.
        public Func<Task>? AfterFirstScript { get; set; }

        public List<KeyMoveAlert> Alerts { get; } = [];

        private RedisKey ClaimKey => Kit.Names.Claim(_app);

        // A start that approved both sides and has not committed.
        public async Task<string> ApproveConfirmedAsync()
        {
            await Kit.Db.HashDeleteAsync(Kit.StateKey, StateFields.CommitBegun);
            var id = (await Kit.Store.ReadAsync(Group, CancellationToken.None))!.Id;
            var approved = StateRecord.FormatApprovedModes(id, ReplicaMode.Confirmed, ReplicaMode.Confirmed);
            await Kit.Db.HashSetAsync(Kit.StateKey, StateFields.ApprovedReplicaModes, approved);
            return approved;
        }

        public async Task<string?> ApprovedAsync() => await Kit.Db.HashGetAsync(Kit.StateKey, StateFields.ApprovedReplicaModes);

        public async Task SetMarkerAsync() => await Kit.Db.HashSetAsync(Kit.StateKey, StateFields.CommitBegun, (await Kit.Store.ReadAsync(Group, CancellationToken.None))!.Id);

        public Task<bool> AcceptAsync(string confirm = ApprovalKinds.UnconfirmedWritesConfirmation, RecordSide side = RecordSide.Dst, string operatorId = "alice") =>
            Commands().AcceptUnconfirmedWritesAsync(side, confirm, operatorId, CancellationToken.None);

        public Task<bool> GoOnAsync(TimeSpan unanswered) =>
            Commands().GoOnWithPrimaryOnlyAsync(RecordSide.Dst, unanswered, _ => Leads ? new LeaseFence(Kit.Names.Lead(Group), Token) : null, CancellationToken.None);

        public Task<bool> LeadAsync(string token = Token) => Kit.Db.StringSetAsync(Kit.Names.Lead(Group), token);

        public Task<bool> PlantClaimAsync(string status, string token) => Kit.Db.HashSetAsync(ClaimKey, "imd:" + Group, $"{status}|{token}|inst|");

        public Task<bool> PlantModeAsync(string mode, RecordSide side = RecordSide.Dst) => Kit.Db.StringSetAsync(ModeKey(side), mode);

        public async Task<string?> ModeAsync(RecordSide side = RecordSide.Dst) => await Kit.Db.StringGetAsync(ModeKey(side));

        public async ValueTask DisposeAsync()
        {
            await Kit.Db.KeyDeleteAsync([Kit.Names.Lead(Group), ClaimKey, ModeKey(RecordSide.Src), ModeKey(RecordSide.Dst)]);
            await Kit.DisposeAsync();
        }

        private StageCommands Commands()
        {
            string[] groups = OtherGroup is null ? [Group] : [OtherGroup, Group];

            // The cache of the other group is one that would refuse the command if that group were moving.
            // The state lists the cache "a", so the node registers it.
            KeyMoveCache[] registered = [.. caches.Select(cache => cache with { Group = Group }), Cache("a") with { Group = Group }];
            if (OtherGroup is not null)
            {
                registered = [.. registered, Cache("kept", atMostOnce: true) with { Group = OtherGroup }];
            }

            var parts = new ReplicaCommandParts(
                new RedisReplicaModes(Kit.Db, Kit.Names, _app, Kit.Scripts), ReadClaimAsync, groups, registered, Alerts.Add);
            return new StageCommands(Kit.Store, HookedScripts(), Kit.Names, replicas: parts);
        }

        private MoveScripts HookedScripts()
        {
            if (AfterFirstScript is not { } after)
            {
                return Kit.Scripts;
            }

            var database = InterceptingProxy.Wrap(Kit.Db, (method, arguments) =>
            {
                if (method.Name != nameof(IDatabase.ScriptEvaluateAsync) || AfterFirstScript is null)
                {
                    return InterceptingProxy.Proceed;
                }

                AfterFirstScript = null;
                return ThenAsync((Task<RedisResult>)method.Invoke(Kit.Db, arguments)!, after);
            });
            return new MoveScripts(database, true, RedisFixture.GetPrimaryVersion(Kit.Mux));

            static async Task<RedisResult> ThenAsync(Task<RedisResult> script, Func<Task> then)
            {
                var result = await script;
                await then();
                return result;
            }
        }

        private RedisKey ModeKey(RecordSide side) => Kit.Names.ReplicaMode(_app, SideCapabilities.Label(side));

        private async Task<ClaimValue?> ReadClaimAsync(string group, CancellationToken cancellationToken)
        {
            var read = (string?)await Kit.Db.HashGetAsync(ClaimKey, "imd:" + group);
            if (AfterClaimRead is { } after)
            {
                await after();
            }

            return ClaimGrammar.Parse(read);
        }
    }
}
