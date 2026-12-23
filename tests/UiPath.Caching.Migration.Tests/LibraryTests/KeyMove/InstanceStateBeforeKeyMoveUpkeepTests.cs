using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The leader's control upkeep of an instance enrollment that a finished key move has outgrown: the initial Off is looked at though upkeep leaves Off alone, and a failed read of the key move leaves the plain conflict.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceStateBeforeKeyMoveUpkeepTests(TwoServerFixture fixture)
{
    private const string KeyMoveId = "km0123456789abcdef0123456789abcdef";

    [Fact]
    public async Task An_initial_enrollment_older_than_a_finished_key_move_is_reported_with_the_guide_to_follow_and_is_not_rebuilt()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        var (kind, detail) = rk.Reports.Should().ContainSingle().Subject;
        kind.Should().Be("instance_state_before_key_move");
        detail.Should().Contain(rk.Kit.Group).And.Contain($"ep {state.Ep}, id {state.Id}").And.Contain($"ep {state.Ep + 10}, id {KeyMoveId}");
        detail.Should().Contain("docs/how-to/key-move.md").And.NotContain("remove").And.NotContain("delete");
        (await rk.Kit.ReadStateAsync())!.Identity.Should().Be(state.Identity, "upkeep reports an Off enrollment and never rebuilds it");
    }

    [Theory]
    [InlineData("none")]
    [InlineData("unfinished")]
    public async Task An_initial_enrollment_with_no_finished_key_move_behind_the_source_record_is_reported_as_a_plain_identity_conflict(string keyMove)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: false, stateRecord: keyMove == "unfinished");

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict");
    }

    [Fact]
    public async Task A_failed_read_of_the_key_move_is_no_upkeep_failure_and_leaves_the_plain_conflict()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var kit = rk.Kit;
        var unreadable = new FinishedFormatMoveReader(MoveViews.Create(Failing(kit.RawSrc), kit.RawDst, kit.SrcPrefix, kit.DstPrefix), kit.Conns, kit.Placement);
        var upkeep = new InstanceControlUpkeep(rk.Records, kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), unreadable);

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failed_diagnostic_read_never_keeps_the_claim_recovery_from_running(bool failingRead)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await InitialEnrollmentAsync(rk);
        var claimReads = 0;
        kit.BeforeHashGetAllOf = (_, key) => claimReads += key == rk.SrcClaimKey || key == rk.DstClaimKey ? 1 : 0;
        IRecordReader records = failingRead ? new UnreadableRecords() : rk.Records;
        var upkeep = new InstanceControlUpkeep(records, kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), rk.FinishedFormat);

        await upkeep.CheckOnceAsync(kit.Group, ct);

        claimReads.Should().BePositive("the claim recovery after the check reads the claims of a group that is off, whatever the diagnosis read does");
        rk.Reports.Should().NotContain(report => report.Kind == "upkeep_failed");
    }

    [Theory]
    [InlineData("none")]
    [InlineData("unfinished")]
    [InlineData("finished")]
    public async Task An_initial_enrollment_in_conflict_with_the_source_still_has_its_claims_recovered(string keyMove)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: keyMove == "finished", stateRecord: keyMove == "unfinished");
        var claimReads = 0;
        kit.BeforeHashGetAllOf = (_, key) => claimReads += key == rk.SrcClaimKey || key == rk.DstClaimKey ? 1 : 0;

        await rk.Upkeep.CheckOnceAsync(kit.Group, ct);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be(keyMove == "finished" ? "instance_state_before_key_move" : "identity_conflict");
        claimReads.Should().BePositive("the claim recovery runs for an enrollment that is only looked at, whatever the look finds");
    }

    [Fact]
    public async Task The_claims_are_recovered_before_the_source_is_looked_at()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var order = new List<string>();
        kit.BeforeHashGetAllOf = (_, key) =>
        {
            if (key == rk.SrcClaimKey || key == rk.DstClaimKey)
            {
                order.Add("claim");
            }
        };
        var upkeep = new InstanceControlUpkeep(new WatchedRecords(rk.Records, () => order.Add("source")), kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), rk.FinishedFormat);

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        order.Should().Contain("claim").And.Contain("source");
        order.IndexOf("claim").Should().BeLessThan(order.IndexOf("source"), "a look that stalls must not delay what recovers");
    }

    [Fact]
    public async Task A_start_that_moves_the_enrollment_on_while_it_is_looked_at_raises_no_conflict()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var upkeep = new InstanceControlUpkeep(new WatchedRecords(rk.Records, () => kit.RawDst.HashSet(kit.StateKey, StateFields.Id, "moved-on")), kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), rk.FinishedFormat);

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await kit.ReadStateAsync())!.Id.Should().Be("moved-on");
        rk.Reports.Should().BeEmpty("the enrollment the look began with is gone");
    }

    [Fact]
    public async Task A_start_that_acquires_without_moving_the_identity_leaves_the_plain_conflict()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var upkeep = new InstanceControlUpkeep(new WatchedRecords(rk.Records, () => kit.RawDst.HashSet(kit.StateKey, StateFields.PendToken, new string('a', 32))), kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), rk.FinishedFormat);

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        (await kit.ReadStateAsync())!.Identity.Should().Be(state.Identity, "the acquisition added no new identity");
        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict", "the enrollment is no longer unused, so the report cannot say it is");
    }

    [Fact]
    public async Task An_enrollment_that_holds_an_acquisition_from_the_start_is_still_reported_as_a_plain_conflict()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.PendToken, new string('a', 32));
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);

        await rk.Upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict", "an enrollment that is no longer unused still conflicts with the newer identity");
    }
    [Fact]
    public async Task The_report_names_its_group_when_the_node_gives_a_group_aware_callback()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var alerts = new List<(string Group, string Code, string Detail)>();
        var upkeep = new InstanceControlUpkeep(rk.Records, kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), rk.FinishedFormat, (group, code, detail) => alerts.Add((group, code, detail)));

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        alerts.Should().ContainSingle().Which.Should().Match<(string Group, string Code, string Detail)>(a => a.Group == kit.Group && a.Code == "instance_state_before_key_move");
        rk.Reports.Should().BeEmpty();
    }

    [Fact]
    public async Task A_state_past_its_initial_enrollment_is_reported_as_a_plain_identity_conflict_even_behind_a_finished_key_move()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var moved = await rk.MoveToS1Async();
        await WriteKeyMoveAsync(rk, moved.Ep + 10, finished: true);

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict");
    }

    [Fact]
    public async Task An_initial_enrollment_the_source_has_not_outgrown_needs_nothing()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        await InitialEnrollmentAsync(rk);

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().BeEmpty();
    }

    [Theory]
    [InlineData("timeout", true)]
    [InlineData("redis", true)]
    [InlineData("cancelled", true)]
    [InlineData("timeout", false)]
    [InlineData("redis", false)]
    [InlineData("cancelled", false)]
    public async Task A_failing_alert_callback_never_fails_the_upkeep_check_or_is_told_again(string failure, bool initial)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = initial ? await InitialEnrollmentAsync(rk) : await rk.MoveToS1Async();
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        var told = new List<string>();
        void Sink(string code)
        {
            told.Add(code);
            throw failure switch
            {
                "timeout" => new TimeoutException("the alert sink timed out"),
                "redis" => new RedisTimeoutException(CommandFlags.None, "the alert sink timed out", CommandStatus.Sent),
                _ => new OperationCanceledException("the alert sink gave up"),
            };
        }

        var upkeep = new InstanceControlUpkeep(rk.Records, kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, _) => Sink(kind), rk.FinishedFormat, initial ? (_, code, _) => Sink(code) : null);

        await upkeep.CheckOnceAsync(kit.Group, ct);

        told.Should().Equal(initial ? "instance_state_before_key_move" : "identity_conflict");
    }

    // The durable Off the bootstrap writes, with the identity that created it.
    private static async Task<StateRecord> InitialEnrollmentAsync(InstanceRecoveryKit rk)
    {
        var seeded = await rk.Kit.SeedAsync();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.FreshInstance, seeded.Id);
        var state = (await rk.Kit.ReadStateAsync())!;
        state.IsInitialEnrollment.Should().BeTrue();
        return state;
    }

    // The group's key move as it stays on the source: its control record, and its own state hash, which the instance move's check reads.
    private static async Task WriteKeyMoveAsync(InstanceRecoveryKit rk, long ep, bool finished, bool stateRecord = false)
    {
        var kit = rk.Kit;
        await kit.RawSrc.HashSetAsync(kit.SrcRecord,
        [
            new(StateFields.Ep, ep), new(StateFields.Id, KeyMoveId), new(StateFields.State, KeyMoveStates.Done), new(StateFields.Direction, "fwd"), new(StateFields.Durable, "1"),
        ]);
        if (finished || stateRecord)
        {
            var key = new MoveKeyNames(string.Empty, kit.LibraryPrefix, cluster: false).State(kit.Group);
            await kit.RawSrc.HashSetAsync(key,
            [
                new(StateFields.Ep, ep), new(StateFields.Id, KeyMoveId), new(StateFields.State, KeyMoveStates.Done), new(StateFields.Direction, "fwd"), new(StateFields.Durable, "1"),
                new(StateFields.Swept, finished ? KeyMoveId : string.Empty),
            ]);
        }
    }

    // A source whose state hash cannot be read, as under a timeout or an ACL refusal.
    private static IDatabase Failing(IDatabase prefixed)
    {
        return InterceptingProxy.Wrap(prefixed, (method, _) =>
            method.Name == nameof(IDatabase.HashGetAllAsync) ? Task.FromException<HashEntry[]>(new TimeoutException("the source is down")) : InterceptingProxy.Proceed);
    }

    // The control records as they are, told about each read of all of them before it is made.
    private sealed class WatchedRecords(IRecordReader inner, Action onRead) : IRecordReader
    {
        public Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken)
        {
            onRead();
            return inner.ReadAllAsync(group, cancellationToken);
        }

        public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
            inner.ReadSampledAsync(group, sample, cancellationToken);
    }

    private sealed class UnreadableRecords : IRecordReader
    {
        public Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken) =>
            throw new RedisTimeoutException(CommandFlags.None, "the control records timed out", CommandStatus.Sent);

        public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
            throw new RedisTimeoutException(CommandFlags.None, "the control records timed out", CommandStatus.Sent);
    }
}
