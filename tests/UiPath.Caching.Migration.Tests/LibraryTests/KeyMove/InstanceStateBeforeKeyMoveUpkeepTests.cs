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
    public async Task An_initial_enrollment_older_than_a_finished_key_move_is_reported_with_the_records_to_remove_and_is_not_rebuilt()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        var report = rk.Reports.Should().ContainSingle().Subject;
        report.Kind.Should().Be("instance_state_before_key_move");
        report.Detail.Should().Contain(rk.Kit.Group).And.Contain($"ep {state.Ep}, id {state.Id}").And.Contain($"ep {state.Ep + 10}, id {KeyMoveId}");
        foreach (var name in rk.Kit.Placement.EnrollmentRecordNames(rk.Kit.Group))
        {
            report.Detail.Should().Contain(name);
        }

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
    public async Task An_enrollment_record_or_destination_control_record_of_another_identity_is_reported_as_a_plain_identity_conflict()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var state = await InitialEnrollmentAsync(rk);
        await WriteKeyMoveAsync(rk, state.Ep + 10, finished: true);
        await WriteEnrollmentsAsync(rk, state, "used:someoneelse:cs");

        await rk.Upkeep.CheckOnceAsync(rk.Kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict");

        rk.Reports.Clear();
        await WriteEnrollmentsAsync(rk, state, $"used:{state.Id}:{state.CacheSet}");
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.DstRecord, [new(StateFields.Ep, state.Ep + 5), new(StateFields.Id, "newer"), new(StateFields.State, KeyMoveStates.Off), new(StateFields.Durable, "1")]);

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
        var unreadable = new FinishedFormatMoveReader(MoveViews.Create(Failing(kit.RawSrc, kit.SrcMux), kit.RawDst, kit.SrcPrefix, kit.DstPrefix), kit.Conns, kit.Placement);
        var upkeep = new InstanceControlUpkeep(rk.Records, kit.Sequence, rk.Store, rk.Recovery, kit.Options, rk.Time, (kind, detail) => rk.Reports.Add((kind, detail)), unreadable);

        await upkeep.CheckOnceAsync(kit.Group, TestContext.Current.CancellationToken);

        rk.Reports.Should().ContainSingle().Which.Kind.Should().Be("identity_conflict");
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

    // The durable Off the bootstrap writes, with the identity that created it.
    private static async Task<StateRecord> InitialEnrollmentAsync(InstanceRecoveryKit rk)
    {
        var seeded = await rk.Kit.SeedAsync();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.FreshInstance, seeded.Id);
        var state = (await rk.Kit.ReadStateAsync())!;
        state.IsInitialEnrollment.Should().BeTrue();
        await WriteEnrollmentsAsync(rk, state, $"used:{state.Id}:{state.CacheSet}");
        return state;
    }

    private static async Task WriteEnrollmentsAsync(InstanceRecoveryKit rk, StateRecord state, string source)
    {
        var kit = rk.Kit;
        await kit.RawDst.HashSetAsync(kit.Placement.Names(RecordSide.Dst).InstanceEnrollment(kit.Group, RecordSide.Dst), MoveScripts.EnrollmentField, $"used:{state.Id}:{state.CacheSet}");
        await kit.RawSrc.HashSetAsync(kit.Placement.Names(RecordSide.Src).InstanceEnrollment(kit.Group, RecordSide.Src), MoveScripts.EnrollmentField, source);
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
            await kit.SrcMux.GetDatabase().HashSetAsync(key,
            [
                new(StateFields.Ep, ep), new(StateFields.Id, KeyMoveId), new(StateFields.State, KeyMoveStates.Done), new(StateFields.Direction, "fwd"), new(StateFields.Durable, "1"),
                new(StateFields.Swept, finished ? KeyMoveId : string.Empty),
            ]);
        }
    }

    // A source whose state hash cannot be read, as under a timeout or an ACL refusal.
    private static IDatabase Failing(IDatabase prefixed, ConnectionMultiplexer mux)
    {
        var raw = InterceptingProxy.Wrap(mux.GetDatabase(), (method, _) =>
            method.Name == nameof(IDatabase.HashGetAllAsync) ? Task.FromException<HashEntry[]>(new TimeoutException("the source is down")) : InterceptingProxy.Proceed);
        var failing = InterceptingProxy.Wrap<IConnectionMultiplexer>(mux, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetDatabase) ? raw : InterceptingProxy.Proceed);
        return InterceptingProxy.Wrap(prefixed, (method, _) => method.Name == "get_Multiplexer" ? failing : InterceptingProxy.Proceed);
    }
}
