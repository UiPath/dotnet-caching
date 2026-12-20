using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Once a move has started, every inventory leaves out the keys the start wrote to the move's record, whatever the leader that reads it is configured to allow.
public sealed partial class InstanceMoveGateTests
{
    private const string StoredSource = "v1:AA";
    private const string StoredDestination = "v1:BB";

    [Fact]
    public async Task The_close_inventory_of_a_started_move_reads_the_record_and_not_this_leaders_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, _) = CloseCase();
        input = Recording(input with { AllowedRecords = Record(StoredSource, StoredDestination) }, requests) with
        {
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10, AllowedSourceKeys: ["from-this-leaders-settings"]),
        };

        await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        requests.Should().NotBeEmpty();
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Fact]
    public async Task The_copy_inventories_of_a_started_move_read_the_record_on_both_sides()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, target) = CopyCase();
        input = Recording(input with { AllowedRecords = Record(StoredSource, StoredDestination) }, requests);

        await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        requests.Select(read => read.Role).Distinct().Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Fact]
    public async Task A_started_move_with_no_readable_record_has_no_inventory()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, _) = CloseCase();
        input = Recording(input with { AllowedRecords = new FakeAllowedKeyRecords() }, requests);

        var failures = await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        requests.Should().BeEmpty("no scan is made that could count or miss a key the start approved");
        failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseInventory && failure.Reason == InstanceMover.AllowedKeysWait);
    }

    [Fact]
    public async Task A_started_move_whose_record_store_cannot_be_read_has_no_inventory()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, _) = CloseCase();
        input = Recording(input with { AllowedRecords = null }, requests);

        var failures = await InstanceMoveGates.CloseInventoryAsync(input, Ct);

        requests.Should().BeEmpty();
        failures.Should().Contain(failure => failure.Reason == InstanceMover.AllowedKeysWait);
    }

    [Fact]
    public async Task Before_the_start_the_inventory_still_takes_this_nodes_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var records = new FakeAllowedKeyRecords();
        var input = Recording(Ready() with { AllowedRecords = records }, requests);

        await CheckAsync(input);

        requests.Should().NotBeEmpty();
        requests.Should().OnlyContain(read => read.Request.Allowed == null);
        records.Reads.Should().Be(0, "a fresh start has no record to read");
    }

    [Fact]
    public async Task A_new_leader_recovering_a_pending_start_reads_the_keys_the_start_wrote_and_not_its_own_settings()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, pending) = PendingStart(Record(StoredSource, StoredDestination), requests);
        input = input with
        {
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10, AllowedSourceKeys: ["app:newly-allowed"]),
            AllowedKeyRefusal = new GateFailure(KeyMoveGateIds.StartAllowedKey, "src:cache_pattern:app:newly-allowed"),
        };

        var decision = await RecoverAsync(input, pending);

        decision.Failures.Should().NotContain(failure => failure.Gate == KeyMoveGateIds.StartAllowedKey);
        requests.Select(read => read.Role).Distinct().Should().BeEquivalentTo([RecordSide.Src, RecordSide.Dst]);
        requests.Should().OnlyContain(read => read.Request.Allowed != null && read.Request.Allowed.Signature == "AA|BB");
    }

    [Fact]
    public async Task A_new_leader_recovering_a_pending_start_without_a_readable_record_fails_closed()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, pending) = PendingStart(new FakeAllowedKeyRecords(), requests);

        var decision = await RecoverAsync(input, pending);

        requests.Should().BeEmpty("a start that wrote no readable record has no inventory to approve");
        decision.Approval.Should().BeNull();
        decision.Failures.Should().Contain(failure => failure.Reason == InstanceMover.AllowedKeysWait);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Switching_a_group_whose_record_cannot_be_read_is_refused_on_entry_and_on_recovery(bool resume)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Switching);
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior) with { AllowedRecords = new FakeAllowedKeyRecords() };
        input = input with { Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = true } } };

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeSwitchAsync(input, PlannerKit.Defaults, target, Ct);

        verdict.Approval.Should().BeNull("no approval lets the NoOrigin writes close for a group whose keys cannot be read");
        verdict.Failures.Should().ContainSingle().Which.Reason.Should().Be(InstanceMover.AllowedKeysWait);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Switching_a_group_whose_record_read_fails_is_refused_with_the_read_failure_on_entry_and_on_recovery(bool resume)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Switching);
        var pending = ToPending(prior, target);
        var input = CopyInput(prior, resume ? pending : prior) with { AllowedRecords = new FakeAllowedKeyRecords { ReadFailure = new TimeoutException() } };
        input = input with { Start = input.Start with { Facts = new FakeGroupFacts { NoOrigin = true } } };

        var verdict = resume
            ? await RecoverAsync(input, pending)
            : await InstanceMoveGates.BeforeSwitchAsync(input, PlannerKit.Defaults, target, Ct);

        verdict.Approval.Should().BeNull();
        verdict.Failures.Should().ContainSingle().Which.Reason.Should().Be("read_timeout");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_start_whose_allowed_keys_are_not_written_gives_back_the_claim_it_took_and_stops(bool takeClaim)
    {
        var prior = PlannerKit.State(KeyMoveStates.Off) with { Direction = "none" };
        var target = TwoServerKit.Target(prior);
        var input = Ready() with { AllowedRecords = new FakeAllowedKeyRecords { WriteResult = false }, ApprovedAllowedKeys = (StoredSource, StoredDestination) };
        var claim = new FakeMoveClaim();
        var services = new StageDriverServices(null!, null!, null!, null!, null!, null!, null!, null!, claim, null!, null!, _ => true);
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var driver = new StageDriver(services, new StageDriverOptions(), new KeyMoveStateOptions(), null!, new ViewStability(time), time);
        var spec = new TransitionSpec("X1", KeyMoveStates.Preparing, "fwd", 0, TakeClaim: takeClaim);

        var result = await driver.AllowedKeysUnwrittenAsync(Group, target, input, spec, OwnToken, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.StateChanged, Detail: StageDriver.AllowedKeysNotWritten));
        claim.Calls.Contains("release-pend").Should().Be(takeClaim, "only a start that took the claim gives it back");
    }

    [Fact]
    public async Task Close_refuses_a_canary_made_for_other_allowed_keys()
    {
        var (input, target) = CloseCase();
        var copied = input.Start.State;
        input = input with
        {
            AllowedRecords = Record(StoredSource, StoredDestination),
            ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, input.Time.GetUtcNow(), input.Time) with { AllowedSignature = "CC|BB" }),
        };

        var decision = await InstanceMoveGates.BeforeCloseAsync(input, CloseOptions, target, Ct);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().Contain(failure => failure.Gate == KeyMoveGateIds.CloseCanary);
    }

    [Fact]
    public async Task The_approval_of_a_later_step_binds_the_sum_of_the_record_it_read()
    {
        var (input, target) = CopyCase();
        var records = Record(StoredSource, StoredDestination);
        input = Recording(input with { AllowedRecords = records }, []);

        var decision = await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        var write = decision.Approval!.ForWrite(input.Time.GetUtcNow());
        write!.AllowedRecord.Should().Be((records.Key(Group), InstanceAllowedKeys.FromEncoded(1, (StoredSource, StoredDestination)).Sum));
    }

    [Fact]
    public async Task The_start_approval_binds_the_checksum_of_the_record_it_will_write_before_the_state_leaves_off()
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(prior);
        var records = new FakeAllowedKeyRecords();
        input = WithViews(input with { Start = input.Start with { State = prior }, AllowedRecords = records, ApprovedAllowedKeys = (StoredSource, StoredDestination) });

        var decision = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, target);

        decision.Failures.Should().BeEmpty();
        decision.Approval!.ForWrite(input.Time.GetUtcNow())!.AllowedRecord.Should().Be((records.Key(Group), InstanceAllowedKeys.Checksum(target.MoveId ?? target.Ep, StoredSource, StoredDestination)));
        records.Reads.Should().Be(0, "the record does not exist yet; the start writes it");
    }

    [Fact]
    public async Task A_pending_hash_matches_its_approval_whatever_old_allowed_key_fields_it_holds()
    {
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var pending = ToPending(prior, TwoServerKit.Target(prior, KeyMoveStates.Switching));
        var approval = InstanceGateApproval.ForPending(Group, pending, new GenerationPair(Generation, Generation), time.GetUtcNow().AddSeconds(6), time, TimeSpan.FromSeconds(1));

        approval.Matches(Group, pending).Should().BeTrue();
        approval.Matches(Group, pending.With(("ak:src", "v1:CC"))).Should().BeTrue("the state no longer carries the allowed keys, so a field of an older move is no part of the match");
    }

    private static FakeAllowedKeyRecords Record(string source, string destination) => new FakeAllowedKeyRecords().With(Group, (source, destination));

    private static (InstanceMoveGateInput Input, StateRecord Pending) PendingStart(
        FakeAllowedKeyRecords records, List<(RecordSide Role, GateInventoryRead Request)> requests)
    {
        var input = Ready() with { AllowedRecords = records };
        var prior = input.Start.State with { Direction = "none" };
        var target = TwoServerKit.Target(prior);
        var pending = ToPending(prior, target);
        return (Recording(input with { Start = input.Start with { State = prior } }, requests), pending);
    }

    private static InstanceMoveGateInput Recording(InstanceMoveGateInput input, List<(RecordSide Role, GateInventoryRead Request)> requests) => input with
    {
        Source = input.Source with { Inventory = (_, request, token) => Record(RecordSide.Src, request, requests, token) },
        Destination = input.Destination with { Inventory = (_, request, token) => Record(RecordSide.Dst, request, requests, token) },
    };

    private static Task<(InstanceInventory Inventory, bool Reused)> Record(
        RecordSide role, GateInventoryRead request, List<(RecordSide Role, GateInventoryRead Request)> requests, CancellationToken token)
    {
        requests.Add((role, request));
        _ = token;
        return Task.FromResult((Inventory(), false));
    }
}
