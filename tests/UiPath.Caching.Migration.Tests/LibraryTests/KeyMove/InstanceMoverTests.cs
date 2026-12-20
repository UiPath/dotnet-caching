using System.Net;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class InstanceMoverTests(TwoServerFixture fixture)
{
    // The most steps a test drives before it gives up: far above what a handful of keys on a test server needs.
    private const int MaxSteps = 5_000;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    public async Task A_clean_pass_and_a_confirming_pass_move_every_key_and_certify_the_drain(bool scripts, bool reverse, bool typed)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        string[] keys = [kit.LibraryPrefix + "a", kit.LibraryPrefix + "b", kit.LibraryPrefix + "c"];
        foreach (var key in keys)
        {
            await Raw(kit, source).StringSetAsync(Data(kit, source, key), "v-" + key);
        }

        var run = Run(kit, typed: typed);

        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        var first = steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended!;
        first.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 3, Failed: 0));
        steps[^1].Ended.Should().Be(new InstanceMoverPass(Confirming: true, Counted: true, Restarts: 0, Moved: 0, Failed: 0));
        foreach (var key in keys)
        {
            (await Raw(kit, target).StringGetAsync(Data(kit, target, key))).Should().Be((RedisValue)("v-" + key));
            (await Raw(kit, source).KeyExistsAsync(Data(kit, source, key))).Should().BeFalse();
        }

        var generations = await GenerationsAsync(kit);
        var certificate = run.Mover.Certificate!;
        certificate.Should().Be(new InstanceDrainCertificate(kit.Group, state.Id, state.MoveId!.Value, state.Direction, run.Mover.ScanPlan, InstanceAllowedKeys.Persisted(state)!.Signature, generations, 0));
        steps[^1].Certificate.Should().BeSameAs(certificate);
        certificate.IsCurrent(state, generations, run.Mover.ScanPlan).Should().BeTrue();
        run.ScanArguments.Should().NotBeEmpty().And.OnlyContain(arguments => arguments.Contains("TYPE") == typed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_owned_keys_of_the_scanned_kinds_move_and_a_plan_that_names_hashes_moves_them_before_the_certificate(bool typed)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var owned = kit.LibraryPrefix + "c1:owned";
        var hash = kit.LibraryPrefix + "c1:hash";
        var foreign = kit.LibraryPrefix + "other:foreign";
        await kit.RawSrc.StringSetAsync(owned, "v1");
        await kit.RawSrc.HashSetAsync(hash, "f", "v");
        await kit.RawSrc.StringSetAsync(foreign, "kept");
        var strings = Run(kit, typed: typed, owned: kit.LibraryPrefix + "c1:");

        await strings.UntilAsync(InstanceMoverStepKind.Drained);

        (await kit.RawDst.StringGetAsync(owned)).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.HashGetAsync(hash, "f")).Should().Be((RedisValue)"v");
        (await kit.RawSrc.StringGetAsync(foreign)).Should().Be((RedisValue)"kept");
        (await kit.RawDst.KeyExistsAsync(foreign)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(kit.SrcRecord)).Should().BeTrue("a record of the move is never a key to move");

        // A plan that names hashes copies the hash key; the confirming pass then finds neither kind on the source, and only it certifies the drain.
        var later = kit.LibraryPrefix + "c1:later";
        await kit.RawSrc.StringSetAsync(later, "v2");
        var both = Run(kit, typed: typed, owned: kit.LibraryPrefix + "c1:", scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String), new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.Hash)]);
        var steps = await both.UntilAsync(InstanceMoverStepKind.Drained);

        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended.Should().Be(new InstanceMoverPass(Confirming: false, Counted: true, Restarts: 0, Moved: 2, Failed: 0));
        steps[^1].Ended.Should().Be(new InstanceMoverPass(Confirming: true, Counted: true, Restarts: 0, Moved: 0, Failed: 0));
        (await kit.RawDst.HashGetAllAsync(hash)).Should().Equal(new HashEntry("f", "v"));
        (await kit.RawSrc.KeyExistsAsync(hash)).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(later)).Should().Be((RedisValue)"v2");
        both.Mover.Certificate!.ScanPlan.Should().Be(both.Mover.ScanPlan).And.NotBe(strings.Mover.ScanPlan, "the certificate binds the plan that names the hashes");
    }

    [Fact]
    public async Task A_hash_the_copy_refuses_fails_every_pass_and_raises_one_alert()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var hash = kit.LibraryPrefix + "c1:wide";
        await kit.RawSrc.HashSetAsync(hash, [new HashEntry("a", "1"), new HashEntry("b", "2"), new HashEntry("c", "3")]);
        var run = Run(kit, scans: [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.Hash)], maxHashFields: 2);

        var steps = await run.PassesAsync(3);

        steps.Select(step => step.Ended!).Should().OnlyContain(pass => pass.Failed == 1 && pass.HashRefused == 1 && !pass.Confirming);
        run.Mover.Certificate.Should().BeNull();
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.HashRefusedAlert).Which.Detail.Should().Be($"{kit.Group}:1");
        (await kit.RawSrc.HashLengthAsync(hash)).Should().Be(3);
        (await kit.RawDst.KeyExistsAsync(hash)).Should().BeFalse();
    }

    [Fact]
    public async Task A_pass_begun_before_every_node_acknowledged_never_certifies()
    {
        await using var kit = await OpenAsync(scripts: true);
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "early", "v1");
        var run = Run(kit);

        var early = await run.PassesAsync(3);

        early.Select(step => step.Ended!).Should().OnlyContain(pass => !pass.Counted && !pass.Confirming);
        run.Mover.Certificate.Should().BeNull();
        (await kit.RawDst.StringGetAsync(kit.LibraryPrefix + "early")).Should().Be((RedisValue)"v1");

        var state = await AcknowledgeAsync(kit);
        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        steps.Count(step => step.Kind == InstanceMoverStepKind.PassEnded).Should().BeGreaterThanOrEqualTo(1);
        run.Mover.Certificate!.StateId.Should().Be(state.Id);
    }

    [Fact]
    public async Task A_held_state_waits_and_a_state_that_does_not_copy_stops_the_mover()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var logical = kit.LibraryPrefix + "waits";
        await kit.RawSrc.StringSetAsync(logical, "v1");
        Func<StateRecord, StateRecord> shape = state => state with { HoldOp = "operator" };
        var run = Run(kit, readState: async () => shape((await kit.ReadStateAsync())!));

        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.HeldWait));
        shape = state => state with { State = KeyMoveStates.Copied };
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Stopped(InstanceMover.StateStop));
        shape = state => state with { Durable = false };
        (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Stopped(InstanceMover.StateStop));

        run.ScanArguments.Should().BeEmpty();
        (await kit.RawSrc.StringGetAsync(logical)).Should().Be((RedisValue)"v1");
    }

    [Fact]
    public async Task A_key_only_other_groups_own_stays_on_the_source_and_every_other_key_moves_before_the_drain_is_certified()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var foreign = kit.LibraryPrefix + "c2:k";
        string[] moved = [kit.LibraryPrefix + "c1:k", kit.LibraryPrefix + "plain", kit.LibraryPrefix + "c3:k"];
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup[kit.Group] = ["c1", "c3"];
        space.OwnersByKey[moved[2]] = ["c1", "c3"];
        foreach (var key in moved.Append(foreign))
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v-" + key);
        }

        var run = Run(kit, ownership: InstanceKeyOwners.Of(space, kit.Group));

        await run.UntilAsync(InstanceMoverStepKind.Drained);

        using var scope = new AssertionScope();
        foreach (var key in moved)
        {
            (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, key))).Should().Be((RedisValue)("v-" + key), "no cache outside the group owns " + key);
        }

        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, foreign))).Should().Be((RedisValue)("v-" + foreign));
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, foreign))).Should().BeFalse();
    }

    [Fact]
    public async Task A_key_that_caches_inside_and_outside_the_group_own_fails_every_pass_and_stays()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var shared = kit.LibraryPrefix + "c1:shared";
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup[kit.Group] = ["c1"];
        space.OwnersByKey[shared] = ["c1", "c2"];
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, shared), "v1");
        var run = Run(kit, ownership: InstanceKeyOwners.Of(space, kit.Group));

        var passes = await run.PassesAsync(2);

        passes.Select(step => step.Ended!.Failed).Should().Equal(1, 1);
        run.Mover.Certificate.Should().BeNull();
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, shared))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, shared))).Should().BeFalse();
    }

    [Fact]
    public async Task A_library_key_that_caches_of_two_groups_claim_is_reported_with_its_owners_and_never_deleted_or_copied()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var claimed = kit.LibraryPrefix + "units:claimed";
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup[kit.Group] = ["units"];
        space.OwnersByKey[claimed] = ["roles", "units"];
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, claimed), "v1");
        var run = Run(
            kit,
            ownership: InstanceKeyOwners.Of(space, kit.Group),
            retires: InstanceKeyOwners.RetirementOf(space, kit.Group, new HashSet<string>(["units", "roles"])),
            owners: key => space.OwnersOf(kit.Group, MoveSide.Standard, key));

        var passes = await run.PassesAsync(1);

        passes.Select(step => step.Ended!.Failed).Should().Equal(1);
        run.Reports.Should().Contain(report => report.Kind == InstanceMover.AmbiguousLibraryKeyAlert && report.Detail == $"{kit.Group}:{claimed} owners=roles,units");
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, claimed))).Should().Be((RedisValue)"v1", "a key two caches claim is not deleted");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, claimed))).Should().BeFalse("nor copied");
    }

    [Theory]
    [InlineData("approved", "approved", true)]
    [InlineData("approved", "other", false)]
    [InlineData(null, "mine", false)]
    [InlineData("approved", null, false)]
    [InlineData(null, null, true)]
    public async Task The_mover_copies_and_deletes_only_under_the_library_set_the_start_approved(string? stored, string? local, bool moves)
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var key = kit.LibraryPrefix + "units:k";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v");
        if (stored is not null)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.LibrarySignature, stored);
        }

        var run = Run(kit, librarySignature: local);

        if (moves)
        {
            await run.UntilAsync(InstanceMoverStepKind.Drained);
            (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, key))).Should().Be((RedisValue)"v");
            run.Reports.Should().NotContain(report => report.Kind == InstanceMover.LibrarySetAlert);
            return;
        }

        for (var i = 0; i < 10; i++)
        {
            (await run.Mover.RunOnceAsync(Ct)).Should().Be(InstanceMoverStep.Waiting(InstanceMover.LibrarySetWait));
        }

        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, key))).Should().Be((RedisValue)"v", "nothing is deleted under another set");
        (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, key))).Should().BeFalse("nor copied");
        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.LibrarySetAlert);
    }

    [Fact]
    public async Task A_destination_that_holds_another_value_fails_the_pass_and_raises_its_alert_once_per_run_of_such_passes_and_after_a_reset()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        var (first, second) = (kit.LibraryPrefix + "differs-1", kit.LibraryPrefix + "differs-2");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, first), "v2");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, first), "v1");
        var run = Run(kit);

        var differing = await run.PassesAsync(2);
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, first), "v2");
        var settled = await run.PassesAsync(1);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, second), "v2");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, second), "v1");
        var again = await run.PassesAsync(1);
        run.Mover.Reset();
        var afterReset = await run.PassesAsync(1);

        using var scope = new AssertionScope();
        differing.Select(step => (step.Ended!.Differs, step.Ended.Failed)).Should().Equal((1L, 1L), (1L, 1L));
        settled[0].Ended!.Differs.Should().Be(0);
        again[0].Ended!.Differs.Should().Be(1);
        afterReset[0].Ended!.Differs.Should().Be(1);
        run.Mover.Certificate.Should().BeNull();
        run.Reports.Where(report => report.Kind == InstanceMover.TargetDiffersAlert).Should().HaveCount(3, "a run of differing passes alerts once, and a lost lease starts a new run")
            .And.AllBeEquivalentTo((InstanceMover.TargetDiffersAlert, kit.Group + ":1"));
        (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, second))).Should().Be((RedisValue)"v2", "both copies stay");
        (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, second))).Should().Be((RedisValue)"v1");
    }

    [Fact]
    public async Task A_new_state_identity_drops_the_pass_and_its_certificate()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = await AcknowledgeAsync(kit);
        var identity = state.Id;
        var run = Run(kit, readState: async () => (await kit.ReadStateAsync())! with { Id = identity, AllAck = identity });
        await run.UntilAsync(InstanceMoverStepKind.Drained);
        var old = run.Mover.Certificate!;

        identity = "next";
        await kit.RawSrc.StringSetAsync(kit.LibraryPrefix + "late", "v1");
        var next = await run.Mover.RunOnceAsync(Ct);

        next.Kind.Should().NotBe(InstanceMoverStepKind.Drained);
        run.Mover.Certificate.Should().BeNull();
        old.IsCurrent((await kit.ReadStateAsync())! with { Id = identity, AllAck = identity }, old.Generations, run.Mover.ScanPlan).Should().BeFalse();
    }

    [Fact]
    public async Task A_connection_change_during_a_pass_starts_it_again_from_the_first_primary()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        string[] keys = [kit.LibraryPrefix + "a", kit.LibraryPrefix + "b"];
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(key, "v-" + key);
        }

        // The first promotion script on the Dst sees a reconnect of the Src: the unit abandons and the pass starts again.
        var dst = BeforeFirstScript(kit.RawDst, () => kit.Views.Changes.Observe(RecordSide.Src));
        var run = Run(kit, dst: dst);

        var steps = await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.RestartedAlert).Which.Detail.Should().Be($"{kit.Group}:{InstanceMover.ConnectionRestart}");
        steps.First(step => step.Kind == InstanceMoverStepKind.PassEnded).Ended!.Restarts.Should().Be(1);
        foreach (var key in keys)
        {
            (await kit.RawDst.StringGetAsync(key)).Should().Be((RedisValue)("v-" + key));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_new_rolled_key_restarts_the_pass_once_and_blocks_the_certificate_until_it_is_repaired(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = await AcknowledgeAsync(kit);
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var rolled = kit.LibraryPrefix + "rolled";
        var healthy = kit.LibraryPrefix + "healthy";
        await Raw(kit, source).StringSetAsync(Data(kit, source, rolled), "restored");
        await Raw(kit, source).StringSetAsync(Data(kit, source, healthy), "v1");

        // The target witnessed a source token the source no longer holds: the source went back in time for this key.
        var peer = Records(kit, target, rolled).PeerWitnesses;
        await Raw(kit, target).SetAddAsync(peer, state.Id + "/lost");
        var run = Run(kit);

        var steps = await run.PassesAsync(3);

        run.Reports.Should().ContainSingle(report => report.Kind == InstanceMover.RestartedAlert).Which.Detail.Should().EndWith(InstanceMover.RolledRestart);
        run.Rolls.Count(kit.Group, source).Should().Be(1);
        steps.Select(step => step.Ended!).Should().OnlyContain(pass => pass.Failed == 1);
        run.Mover.Certificate.Should().BeNull();
        (await Raw(kit, target).StringGetAsync(Data(kit, target, healthy))).Should().Be((RedisValue)"v1");
        (await Raw(kit, target).KeyExistsAsync(Data(kit, target, rolled))).Should().BeFalse();

        // The leader's repair flushes the rolled copy and clears the witness held for it; the next confirming pass certifies.
        await Raw(kit, source).KeyDeleteAsync(Data(kit, source, rolled));
        await Raw(kit, target).KeyDeleteAsync(peer);
        await run.UntilAsync(InstanceMoverStepKind.Drained);

        run.Mover.Certificate!.Direction.Should().Be(reverse ? MoverPasses.Reverse : MoverPasses.Forward);
    }

    private static IDatabase Raw(TwoServerKit kit, RecordSide side) => side == RecordSide.Src ? kit.RawSrc : kit.RawDst;

    private static InstanceKeyRecords Records(TwoServerKit kit, RecordSide side, string logical) => kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical);

    private static RedisKey Data(TwoServerKit kit, RecordSide side, string logical) => Records(kit, side, logical).Effect.Data;

    private static async Task<GenerationPair> GenerationsAsync(TwoServerKit kit) => (await ((IGenerationSource)kit.Generations).ReadPairAsync(Ct))!.Value;

    private static async Task<StateRecord> AcknowledgeAsync(TwoServerKit kit)
    {
        var state = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.AllAck, state.Id);
        return (await kit.ReadStateAsync())!;
    }

    private static IDatabase BeforeFirstScript(IDatabase database, Action action)
    {
        var fired = 0;
        return InterceptingProxy.Wrap(database, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync) && Interlocked.Exchange(ref fired, 1) == 0)
            {
                action();
            }

            return InterceptingProxy.Proceed;
        });
    }

    private static MoverRun Run(
        TwoServerKit kit,
        bool typed = true,
        IReadOnlyList<MoveScan>? scans = null,
        Func<Task<StateRecord>>? readState = null,
        IDatabase? dst = null,
        Func<RecordSide, IReadOnlyList<PrimaryMemory>>? headroom = null,
        string? owned = null,
        Func<int>? units = null,
        int scanCount = 1,
        Func<string, InstanceKeyOwnership>? ownership = null,
        int maxHashFields = InstancePromotionOptions.DefaultMaxHashFields,
        Func<string, string>? cacheOf = null,
        Action<string>? moved = null,
        int keyConcurrency = 1,
        Func<string, bool?>? retires = null,
        Func<string, IReadOnlyList<string>>? owners = null,
        string? librarySignature = null)
    {
        var run = new MoverRun();
        var rolls = run.Rolls;
        var witness = new InstanceWitness(kit.Placement, Scripts, kit.Generations, kit.Time, rolls.Report);
        run.Witnesses = witness;
        var src = new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities with { TypedScan = typed }, [owned ?? kit.LibraryPrefix]);
        var dstSide = new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities with { TypedScan = typed }, [owned ?? kit.LibraryPrefix]);
        var sides = new InstanceMoverSides(src, dstSide, Primaries, kit.Generations, kit.Views.Changes, rolls);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(TimeSpan.FromHours(1), TimeSpan.FromSeconds(5), kit.Views.Changes) { MaxHashFields = maxHashFields })
        {
            ScanCount = scanCount,
            KeyConcurrency = keyConcurrency,
            UnavailableAlertSteps = 3,
            Report = (kind, detail) => run.Reports.Add((kind, detail)),
            Ownership = ownership,
            CacheOf = cacheOf,
            Moved = moved,
            Retires = retires,
            OwnersOf = owners,
            LibrarySignature = librarySignature,
        };
        var guard = new InstanceHeadroomGuard(
            (side, _) =>
            {
                run.HeadroomSides.Add(side);
                return Task.FromResult(headroom?.Invoke(side) ?? [new PrimaryMemory(new DnsEndPoint("dst", 1), 1_000, 1L << 40)]);
            },
            options,
            kit.Time);
        scans ??= [new MoveScan(kit.LibraryPrefix + "*", KeyMoveKind.String)];
        run.Mover = new InstanceMover(kit.Group, witness, sides, scans, async _ => readState is null ? await kit.ReadStateAsync() : await readState(), guard, options);
        return run;

        MoveScripts Scripts(RecordSide side) => side == RecordSide.Src
            ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src")
            : kit.DstCapabilities.MoveScriptsOn(dst ?? kit.RawDst, "dst");

        Task<IReadOnlyList<IServer>> Primaries(RecordSide side, CancellationToken cancellationToken)
        {
            var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
            var server = Recording(mux.GetServer(mux.GetEndPoints()[0]), run.ScanArguments);

            // The one test server, listed as many times as the test asks, stands for that many primaries.
            return Task.FromResult<IReadOnlyList<IServer>>([.. Enumerable.Repeat(server, units?.Invoke() ?? 1)]);
        }
    }

    // Records the arguments of every SCAN the server sends.
    private static IServer Recording(IServer server, List<object[]> scans) => InterceptingProxy.Wrap(server, (method, args) =>
    {
        if (method.Name == nameof(IServer.ExecuteAsync) && args is [_, "SCAN", object[] arguments, ..])
        {
            scans.Add(arguments);
        }

        return InterceptingProxy.Proceed;
    });

    private async Task<TwoServerKit> OpenAsync(bool scripts, bool reverse = false)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            if (reverse)
            {
                var copying = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Preparing, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
                var preparing = (await kit.ReadStateAsync())!;
                (await kit.RunAsync(preparing, TwoServerKit.Target(preparing, KeyMoveStates.Copying, MoverPasses.Reverse) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            }

            // The planner gives each move its id when the move starts; the transitions here set states directly, so the test names one.
            var copied = (await kit.ReadStateAsync())!;
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, copied.Ep);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }

    private sealed class MoverRun
    {
        public InstanceMover Mover { get; set; } = null!;

        public InstanceWitness Witnesses { get; set; } = null!;

        public InstanceRollWatch Rolls { get; } = new();

        public List<(string Kind, string Detail)> Reports { get; } = [];

        public List<object[]> ScanArguments { get; } = [];

        public List<RecordSide> HeadroomSides { get; } = [];

        public int HeadroomReads => HeadroomSides.Count;

        // Drives steps until one of the kind; every step is returned, the last one included.
        public async Task<List<InstanceMoverStep>> UntilAsync(InstanceMoverStepKind kind)
        {
            var steps = new List<InstanceMoverStep>();
            for (var i = 0; i < MaxSteps; i++)
            {
                var step = await Mover.RunOnceAsync(Ct);
                steps.Add(step);
                step.Kind.Should().NotBe(InstanceMoverStepKind.Stopped);
                step.Kind.Should().NotBe(InstanceMoverStepKind.Waiting, step.Reason);
                if (kind == InstanceMoverStepKind.PassEnded)
                {
                    step.Kind.Should().NotBe(InstanceMoverStepKind.Drained);
                }

                if (step.Kind == kind)
                {
                    return steps;
                }
            }

            throw new InvalidOperationException($"No {kind} step after {MaxSteps} steps.");
        }

        // Drives steps until that many passes ended without a certificate, and returns those steps.
        public async Task<List<InstanceMoverStep>> PassesAsync(int passes)
        {
            var ended = new List<InstanceMoverStep>();
            while (ended.Count < passes)
            {
                var step = (await UntilAsync(InstanceMoverStepKind.PassEnded))[^1];
                ended.Add(step);
            }

            return ended;
        }
    }
}
