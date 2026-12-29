using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Every script that binds a write to a generation, on a real server in the form that checks the mark: it writes what the form with INFO writes, once per receipt, and refuses with the same code.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MarkedScriptsTests(TwoServerFixture fixture)
{
    private const string Id = "id1";
    private const string Token = "lease1";
    private const string Group = "g1";
    private const string Epoch = "7";

    private static readonly Dictionary<string, Row> Rows = new()
    {
        ["durable"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", null, owner)),
        ["durable, fenced, by a proof"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", kit.Fence, generation: new ConnectionProof(1, owner.RunId, owner.ReplicationId))),
        ["durable, gated"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", kit.Fence, owner, gate: kit.Gate)),
        ["durable, control"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", kit.Fence, owner, control: kit.Bound)),
        ["durable, control, no fence"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", null, owner, control: kit.Bound)),
        ["durable, gated, control"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.DurableOp(kit.State, Id, "rel1", kit.Fence, owner, gate: kit.Gate, control: kit.Bound)),
        ["publication"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.BoundDurableOp(new BoundPublication(kit.State, kit.Control, kit.Fence, 7, Id, owner, KeyMoveStates.Done, "fwd", 1, Fresh: false, Release: "rel1"))),
        ["publication, no fence"] = new(MoveScripts.DurableOwnerChanged, (kit, owner) => MoveScripts.BoundDurableOp(new BoundPublication(kit.State, kit.Control, null, 7, Id, owner, KeyMoveStates.Done, "fwd", 1, Fresh: false))),
        ["control sync"] = new(MoveScripts.ControlGenerationChanged, (kit, owner) => MoveScripts.ControlSyncOp(kit.Fresh, Record(owner))),
        ["control sync over a record"] = new(MoveScripts.ControlGenerationChanged, (kit, owner) => MoveScripts.ControlSyncOp(kit.Control, Record(owner) with { ForwardGeneration = "f1" })),
        ["clear of a finished control"] = new(MoveScripts.ControlGenerationChanged, (kit, owner) => MoveScripts.ClearFinishedControlOp(kit.Control, Id, owner.ControlProof())),
    };

    public static TheoryData<string> Names => [.. Rows.Keys];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_receipt_lets_the_script_write_what_the_form_with_INFO_writes(string name)
    {
        await using var asked = await Kit.CreateAsync(fixture);
        await using var marked = await Kit.CreateAsync(fixture);
        var byInfo = await asked.SendAsync(Rows[name].Op(asked, await asked.InfoGenerationAsync()).Call);
        var generation = await marked.GenerationAsync();
        var guard = marked.Marks.Guard(RecordSide.Dst, Group, generation);
        await guard.TakeAsync(Ct);

        var byMark = await marked.SendAsync(Rows[name].Op(marked, generation).Call.Under(guard));

        byInfo.Should().Be(MoveScripts.Written);
        byMark.Should().Be(MoveScripts.Written);
        (await marked.RecordsAsync()).Should().BeEquivalentTo(await asked.RecordsAsync());
        (await marked.ReceiptsAsync()).Should().BeEmpty("a receipt is for one use");
    }

    // A script whose keys are in two slots fails there.
    [Theory]
    [MemberData(nameof(Names))]
    public async Task On_a_cluster_whose_prefix_has_a_hash_tag_the_mark_is_in_the_slot_of_every_record(string name)
    {
        await using var kit = await Kit.OnClusterAsync();
        var generation = await kit.GenerationAsync();
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, generation);
        await guard.TakeAsync(Ct);

        (await kit.SendAsync(Rows[name].Op(kit, generation).Call.Under(guard))).Should().Be(MoveScripts.Written);
        (await kit.ReceiptsAsync()).Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task Without_a_receipt_the_script_writes_nothing(string name)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var generation = await kit.GenerationAsync();
        var before = await kit.RecordsAsync();

        var code = await kit.SendAsync(Rows[name].Op(kit, generation).Call.Under(kit.Marks.Guard(RecordSide.Dst, Group, generation)));

        code.Should().Be(Rows[name].Refusal);
        (await kit.RecordsAsync()).Should().BeEquivalentTo(before);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_mark_that_was_replaced_after_the_receipt_refuses_the_script(string name)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var generation = await kit.GenerationAsync();
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, generation);
        await guard.TakeAsync(Ct);
        await kit.ReplaceMarkAsync();
        var before = await kit.RecordsAsync();

        var code = await kit.SendAsync(Rows[name].Op(kit, generation).Call.Under(guard));

        code.Should().Be(Rows[name].Refusal);
        (await kit.RecordsAsync()).Should().BeEquivalentTo(before);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_second_send_of_the_same_receipt_is_refused(string name)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var generation = await kit.GenerationAsync();
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, generation);
        await guard.TakeAsync(Ct);
        var call = Rows[name].Op(kit, generation).Call.Under(guard);

        var first = await kit.SendAsync(call);
        await kit.SeedAsync();
        var before = await kit.RecordsAsync();
        var second = await kit.SendAsync(call);

        first.Should().Be(MoveScripts.Written);
        second.Should().Be(Rows[name].Refusal);
        (await kit.RecordsAsync()).Should().BeEquivalentTo(before);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_generation_that_is_no_longer_the_one_of_the_server_gives_no_receipt(string name)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var stale = await kit.GenerationAsync();
        await kit.ReplaceMarkAsync();
        _ = await kit.GenerationAsync();
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, stale);
        await guard.TakeAsync(Ct);

        (await kit.SendAsync(Rows[name].Op(kit, stale).Call.Under(guard))).Should().Be(Rows[name].Refusal);
    }

    [Fact]
    public async Task A_deadline_and_a_lease_still_refuse_a_write_that_has_a_receipt()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var generation = await kit.GenerationAsync();
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, generation);

        await guard.TakeAsync(Ct);
        var late = await kit.SendAsync(MoveScripts.DurableOp(kit.State, Id, string.Empty, kit.Fence, generation, deadline: 1).Call.Under(guard));
        await guard.TakeAsync(Ct);
        var expired = await kit.SendAsync(MoveScripts.DurableOp(kit.State, Id, string.Empty, kit.Fence, generation, gate: kit.Gate with { Deadline = 1 }).Call.Under(guard));
        await guard.TakeAsync(Ct);
        var foreign = await kit.SendAsync(MoveScripts.DurableOp(kit.State, Id, string.Empty, kit.Fence with { Token = "other" }, generation).Call.Under(guard));

        new[] { late, expired, foreign }.Should().Equal(MoveScripts.DurableExpired, MoveScripts.GateExpired, MoveScripts.LeaseNotHeld);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_guarded_commit_begin_needs_a_mark_and_no_receipt(bool gated)
    {
        await using var kit = await Kit.CreateAsync(fixture);
        await kit.Db.HashDeleteAsync(kit.State, StateFields.CommitBegun);
        var guard = kit.Marks.Guard(RecordSide.Dst, Group, null);
        var call = MoveScripts.CommitBeginOp(kit.State, Id, kit.Fence, guarded: true, gated ? kit.Gate : null).Call;

        var without = await kit.SendAsync(call.Under(guard));
        await guard.TakeAsync(Ct);
        var with = await kit.SendAsync(call.Under(guard));

        without.Should().Be(MoveScripts.DurableGenerationUnverified);
        with.Should().Be(MoveScripts.Written);
        (await kit.Db.HashGetAsync(kit.State, StateFields.CommitBegun)).Should().Be(Id);
    }

    [Fact]
    public async Task The_activation_probe_reads_a_generation_first_so_a_server_that_can_make_a_mark_passes()
    {
        await using var kit = await Kit.CreateAsync(fixture);

        (await MoveScripts.CanGuardActivationAsync(kit.Db, kit.State, Ct, kit.Marks.Guard(RecordSide.Dst, Group, null))).Should().BeTrue();
        (await kit.Db.HashExistsAsync(kit.Marks.Key, "g")).Should().BeTrue();
    }

    [Fact]
    public async Task The_settle_is_confirmed_once_per_receipt_and_only_in_the_settled_generation()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        await kit.Db.HashSetAsync(kit.Control, MoveScripts.ExitFenceEpochField, "8");
        var generation = await kit.GenerationAsync();
        var text = generation.RunId + ":" + generation.ReplicationId;

        var confirmed = await ConfirmAsync(generation);
        var again = await ConfirmAsync(generation);
        await kit.ReplaceMarkAsync();
        var changed = await ConfirmAsync(generation);

        new[] { confirmed, again, changed }.Should().Equal(MoveScripts.Written, MoveScripts.Written, MoveScripts.ControlGenerationChanged);

        Task<long> ConfirmAsync(ServerGeneration settled) =>
            kit.Scripts.ConfirmExitSettleAsync(kit.Control, Id, 8, text, kit.Marks.Guard(RecordSide.Dst, Group, settled));
    }

    [Fact]
    public async Task The_fence_stores_and_returns_the_generation_with_the_id_of_the_mark()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var keys = new CheckpointKeys(kit.Control, "lib:tokens", "lib:peers");

        var (receipt, reason) = await kit.Scripts.FenceExitAsync(keys, Id, 7, 8, await kit.Marks.GuardNowAsync(RecordSide.Dst, Group, Ct));

        reason.Should().BeNull();
        var generation = await kit.GenerationAsync();
        var text = generation.RunId + ":" + generation.ReplicationId;
        receipt!.FencedGeneration.Should().Be(text);
        receipt.LiveGeneration.Should().Be(text);
        (await kit.Db.HashGetAsync(kit.Control, MoveScripts.ExitFenceGenerationField)).Should().Be(text);
    }

    [Fact]
    public async Task A_fence_in_a_generation_that_cannot_be_read_writes_nothing()
    {
        await using var kit = await Kit.CreateAsync(fixture);
        var keys = new CheckpointKeys(kit.Control, "lib:tokens", "lib:peers");

        var (receipt, reason) = await kit.Scripts.FenceExitAsync(keys, Id, 7, 8, kit.Marks.Guard(RecordSide.Dst, Group, null));

        receipt.Should().BeNull();
        reason.Should().Be("exit_fence_requires_primary");
        (await kit.Db.HashExistsAsync(kit.Control, MoveScripts.ExitFenceEpochField)).Should().BeFalse();
    }

    [Fact]
    public void A_guard_on_an_operation_without_scripts_refuses_as_today()
    {
        var guard = new MarkGuard(null!, "mark", RecordSide.Dst, Group, new ServerGeneration("run", "m"));
        HashEntry[] held = [new(StateFields.Id, Id)];

        MoveScripts.DurableOp("state", Id, string.Empty, null, new ServerGeneration("run", "m")).Under(guard).Plan(held).Code.Should().Be(MoveScripts.DurableGenerationUnverified);
        MoveScripts.CommitBeginOp("state", Id, null, guarded: true).Under(guard).Plan(held).Code.Should().Be(MoveScripts.DurableGenerationUnverified);
        MoveScripts.ControlSyncOp("control", Record(new ServerGeneration("run", "m"))).Under(guard).Plan(held).Code.Should().Be(MoveScripts.ControlGenerationChanged);
        MoveScripts.ClearFinishedControlOp("control", Id, "|run:m|").Under(guard).Plan(held).Code.Should().Be(MoveScripts.ControlGenerationChanged);
    }

    [Fact]
    public void An_operation_that_binds_no_generation_takes_no_guard()
    {
        var op = MoveScripts.ControlCommitOp("control", 7, Id);

        op.Under(null).Should().BeSameAs(op);
        FluentActions.Invoking(() => op.Under(new MarkGuard(null!, "mark", RecordSide.Dst, Group, null))).Should().Throw<InvalidOperationException>();
    }

    private static ControlRecord Record(ServerGeneration owner) =>
        new(8, "id2", KeyMoveStates.Copying, "fwd", "1", KeyMoveStates.Done, "fwd", "1", Epoch, Id, [("c1", "n1"), ("c2", "n2")]) { RecoveryGeneration = owner };

    private sealed record Row(long Refusal, Func<Kit, ServerGeneration, RecordOp> Op);

    private sealed class Kit : IAsyncDisposable
    {
        private readonly ConnectionMultiplexer _mux;

        private Kit(ConnectionMultiplexer mux, string prefix, bool cluster)
        {
            _mux = mux;
            Db = mux.GetDatabase().WithKeyPrefix(prefix);
            var names = new MoveKeyNames(prefix, "lib:", cluster);
            (State, Control, Fresh, Allowed) = (names.State(Group), names.Control(Group, names.FixedContractSlot), names.Control("g2", names.FixedContractSlot), names.AllowedKeys(Group));
            Fence = new LeaseFence(names.Lead(Group), Token);
            Marks = new MoveMarks(_ => Db, names.Mark, "n1", new ManualTimeProvider());
            Scripts = new MoveScripts(Db, true, null);
            Gate = new InstanceGateWrite(long.MaxValue / 1024, [new(StateFields.CopiedAt, "11"), new(StateFields.CanaryAt, string.Empty)], (Allowed, "sum1"));
        }

        public IDatabase Db { get; }

        public MoveMarks Marks { get; }

        public MoveScripts Scripts { get; }

        public RedisKey State { get; }

        public RedisKey Control { get; }

        public RedisKey Fresh { get; }

        public RedisKey Allowed { get; }

        public LeaseFence Fence { get; }

        public InstanceGateWrite Gate { get; }

        public BoundControl Bound => new(Control, 7, KeyMoveStates.Done, "fwd", 1);

        public static async Task<Kit> CreateAsync(TwoServerFixture fixture)
        {
            Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
            return await SeededAsync(new Kit(await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},allowAdmin=true"), $"k{Guid.NewGuid():N}:", cluster: false));
        }

        public static async Task<Kit> OnClusterAsync()
        {
            var connection = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
            Assert.SkipUnless(!string.IsNullOrWhiteSpace(connection), "Set REDIS_CLUSTER_CONNECTION_STRING to a Redis Cluster to run.");
            return await SeededAsync(new Kit(await ConnectionMultiplexer.ConnectAsync(connection + ",allowAdmin=true"), $"{{k{Guid.NewGuid():N}}}:", cluster: true));
        }

        /// <summary>A pending state and its committed control, with the lease and the allowed-keys record the gated forms check.</summary>
        public async Task SeedAsync()
        {
            await Db.KeyDeleteAsync([State, Control, Fresh, Allowed, Fence.Key]);
            await Db.HashSetAsync(State, [new("id", Id), new("ep", Epoch), new("st", KeyMoveStates.Done), new("dir", "fwd"), new("nPop", "1"), new("dur", "0"), new("cmt", Id), new("fg", "f0"), new("prg", "r0"), new(StateFields.CopiedAt, "11")]);
            await Db.HashSetAsync(Control, [new("id", Id), new("ep", Epoch), new("st", KeyMoveStates.Done), new("dir", "fwd"), new("np", "1"), new("dur", "1"), new("cl", "c0"), new("c:c0", "OPEN:x")]);
            await Db.HashSetAsync(Allowed, "sum", "sum1");
            await Db.StringSetAsync(Fence.Key, Token);
        }

        public async Task<ServerGeneration> GenerationAsync() => (await Marks.Generations.ReadAsync(RecordSide.Dst, Ct))!.Value;

        public async Task<ServerGeneration> InfoGenerationAsync() => RedisGenerationInfo.Parse(await RedisGenerationInfo.ReadAsync(_mux.GetServers().Single(), Ct))!.Value;

        /// <summary>What a promoted server that misses the mark looks like after the next read of a generation.</summary>
        public async Task ReplaceMarkAsync()
        {
            await Db.KeyDeleteAsync(Marks.Key);
            _ = await GenerationAsync();
        }

        public async Task<long> SendAsync(ScriptCall call) => (long)await call.SendAsync(Db);

        public async Task<Dictionary<string, string>> RecordsAsync()
        {
            var fields = new Dictionary<string, string>();
            foreach (var key in new[] { State, Control, Fresh })
            {
                foreach (var entry in await Db.HashGetAllAsync(key))
                {
                    fields[$"{key}/{entry.Name}"] = entry.Value.ToString();
                }
            }

            return fields;
        }

        public async Task<IEnumerable<string>> ReceiptsAsync() =>
            (await Db.HashKeysAsync(Marks.Key)).Select(field => field.ToString()).Where(field => field.StartsWith("p:", StringComparison.Ordinal));

        public async ValueTask DisposeAsync()
        {
            await Db.KeyDeleteAsync([State, Control, Fresh, Allowed, Fence.Key, Marks.Key]);
            await _mux.DisposeAsync();
        }

        private static async Task<Kit> SeededAsync(Kit kit)
        {
            await kit.SeedAsync();
            return kit;
        }
    }
}
