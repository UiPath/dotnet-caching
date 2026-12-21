using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The upkeep's look at an instance enrollment whose source has moved on, against fake record and key move readers.</summary>
public sealed class InstanceControlUpkeepDiagnosisTests
{
    private const string Group = "g1";

    private readonly Records _records = new();
    private readonly FormatMoves _format = new();
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public async Task An_initial_enrollment_with_a_source_record_above_it_is_a_conflict_that_names_the_source_identity()
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 5, "id");

        var (verdict, srcMissing, srcAhead) = await Upkeep().JudgeAsync(Group, InitialOff(5), diagnoseInitial: true, TestContext.Current.CancellationToken);

        (verdict, srcMissing, srcAhead).Should().Be((UpkeepVerdict.IdentityConflict, false, (9L, "km")));
    }

    [Fact]
    public async Task The_ordinary_check_does_not_look_at_an_initial_enrollment_at_all()
    {
        _records.Add(RecordSide.Src, 9, "km");

        var (verdict, _) = await Upkeep().CheckAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
        _records.Reads.Should().Be(0);
    }

    [Theory]
    [InlineData(false, 5)]
    [InlineData(false, 3)]
    [InlineData(true, 5)]
    public async Task An_initial_enrollment_is_left_alone_when_the_source_has_not_outgrown_it(bool destinationRecord, long ep)
    {
        _records.Add(destinationRecord ? RecordSide.Dst : RecordSide.Src, ep, "id");

        var (verdict, _, srcAhead) = await Upkeep().JudgeAsync(Group, InitialOff(5), diagnoseInitial: true, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
        srcAhead.Should().BeNull();
    }

    [Fact]
    public async Task A_destination_record_above_an_initial_enrollment_and_a_source_record_without_an_ep_do_not_count()
    {
        _records.Add(RecordSide.Dst, 9, "km");
        _records.Add(RecordSide.Src, null, "km");

        var (verdict, _, _) = await Upkeep().JudgeAsync(Group, InitialOff(5), diagnoseInitial: true, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
    }

    [Fact]
    public async Task An_off_state_that_is_not_the_initial_enrollment_is_never_looked_at()
    {
        _records.Add(RecordSide.Src, 9, "km");

        var (verdict, _, _) = await Upkeep().JudgeAsync(Group, InitialOff(5) with { NPop = 1 }, diagnoseInitial: true, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
        _records.Reads.Should().Be(0);
    }

    [Fact]
    public async Task A_source_record_above_a_rebuildable_state_is_a_conflict_with_its_identity_and_a_destination_one_has_none()
    {
        var state = Copying(5);
        _records.Add(RecordSide.Src, 9, "km");
        var source = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);
        var sourceAhead = await Upkeep().JudgeAsync(Group, state, diagnoseInitial: false, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Dst, 9, "km");
        var destination = await Upkeep().JudgeAsync(Group, state, diagnoseInitial: false, TestContext.Current.CancellationToken);

        source.Verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        sourceAhead.SrcAhead.Should().Be((9L, "km"));
        destination.Should().Be((UpkeepVerdict.IdentityConflict, true, null));
    }

    [Fact]
    public async Task A_rebuildable_state_with_whole_records_is_healthy_and_one_with_a_low_or_incomplete_record_is_rebuilt()
    {
        var state = Copying(5);
        _records.Add(RecordSide.Src, 5, "id", complete: true);
        _records.Add(RecordSide.Dst, 5, "id", complete: true);
        var healthy = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Src, 5, "id", complete: true);
        _records.Add(RecordSide.Dst, 4, "id", complete: true);
        var low = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Src, 5, "id", complete: false);
        var incomplete = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        healthy.Should().Be((UpkeepVerdict.Healthy, false));
        low.Verdict.Should().Be(UpkeepVerdict.Rebuild);
        incomplete.Verdict.Should().Be(UpkeepVerdict.Rebuild);
    }

    [Fact]
    public async Task A_finished_key_move_gives_the_advice_with_the_records_to_remove()
    {
        _format.Result = FormatMoveCheck.Finished;

        var advice = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5, "old"), (9, "km"), TestContext.Current.CancellationToken);

        advice.Should().Contain("Group g1").And.Contain("ep 5, id old").And.Contain("ep 9, id km")
            .And.Contain("destination state dst:state").And.Contain("source enrollment record src:enrollment");
        _format.Checked.Should().Equal("km");
    }

    [Fact]
    public async Task A_destination_control_record_of_another_identity_leaves_the_conflict_plain()
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 7, "newer");

        var (verdict, _, srcAhead) = await Upkeep().JudgeAsync(Group, InitialOff(5), diagnoseInitial: true, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        srcAhead.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_source_record_that_is_not_a_committed_done_one_leaves_the_conflict_plain(bool uncommitted)
    {
        _records.Add(RecordSide.Src, 9, "km");
        if (uncommitted)
        {
            _records.Clear();
            _records.Add(RecordSide.Src, 9, "km", done: true, durable: false);
        }

        var (verdict, _, srcAhead) = await Upkeep().JudgeAsync(Group, InitialOff(5), diagnoseInitial: true, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        srcAhead.Should().BeNull();
    }

    [Fact]
    public async Task An_enrollment_record_of_another_identity_gives_no_advice()
    {
        _format.Result = FormatMoveCheck.Finished;
        _format.Owned = false;

        var advice = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), TestContext.Current.CancellationToken);

        advice.Should().BeNull();
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_source_identity_that_is_not_a_finished_key_move_gives_no_advice(bool unfinished)
    {
        _format.Result = unfinished ? FormatMoveCheck.Unfinished : FormatMoveCheck.Other;

        var advice = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), TestContext.Current.CancellationToken);

        advice.Should().BeNull();
    }

    [Fact]
    public async Task A_key_move_read_that_fails_gives_no_advice_but_a_cancelled_one_is_cancelled()
    {
        _format.Failure = new TimeoutException("the source is down");
        var failed = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), TestContext.Current.CancellationToken);

        _format.Failure = new OperationCanceledException();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var act = () => Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), cancelled.Token);

        failed.Should().BeNull();
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task Nothing_is_read_without_a_reader_a_source_identity_or_an_initial_enrollment()
    {
        _format.Result = FormatMoveCheck.Finished;
        var ct = TestContext.Current.CancellationToken;

        var withoutReader = await new InstanceControlUpkeep(_records, null!, null!, null!, new KeyMoveStateOptions(), _time)
            .PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), ct);
        var withoutIdentity = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), null, ct);
        var withoutInitial = await Upkeep().PriorStateAdviceAsync(Group, Copying(5), (9, "km"), ct);

        (withoutReader, withoutIdentity, withoutInitial).Should().Be(((string?)null, (string?)null, (string?)null));
        _format.Checked.Should().BeEmpty();
    }

    [Fact]
    public void The_advice_lists_every_record_given_and_keeps_a_surplus_one_unlabelled_and_names_none_when_it_has_none()
    {
        var stale = InitialOff(5, "old");

        var many = InstanceStateBeforeKeyMoveAdvice.Describe(Group, stale, 9, "km", ["a", "b", "c", "d", "e"]);
        var none = InstanceStateBeforeKeyMoveAdvice.Describe(Group, stale, 9, "km", []);

        many.Should().EndWith("destination state a; destination control record b; destination enrollment record c; source enrollment record d; e.");
        none.Should().EndWith("remove the records of that enrollment, then enable the instance move again.");
    }

    private static StateRecord InitialOff(long ep, string id = "id") =>
        FakeStateReader.Record(KeyMoveStates.Off, ep, id, direction: "none", nPop: 0) with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id),
            Values = new Dictionary<string, string> { [StateFields.FreshInstance] = id },
        };

    private static StateRecord Copying(long ep) => FakeStateReader.Record(KeyMoveStates.Copying, ep, nPop: 1);

    private InstanceControlUpkeep Upkeep() => new(_records, null!, null!, null!, new KeyMoveStateOptions(), _time, null, _format);

    private sealed class Records : IRecordReader
    {
        private readonly List<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> _all = [];

        public int Reads { get; private set; }

        public void Add(RecordSide side, long? ep, string id, bool complete = false, bool done = false, bool durable = true)
        {
            var fields = new Dictionary<string, string> { [StateFields.Id] = id };
            if (ep is { } value)
            {
                fields[StateFields.Ep] = value.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }

            if (complete)
            {
                fields[StateFields.Durable] = "1";
                fields["c:a"] = "x";
            }

            if (done)
            {
                fields[StateFields.Durable] = durable ? "1" : "0";
                fields[StateFields.State] = KeyMoveStates.Done;
            }

            _all.Add((side, 0, fields));
        }

        public void Clear() => _all.Clear();

        public Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken)
        {
            Reads++;
            return Task.FromResult<IReadOnlyList<(RecordSide, int, IReadOnlyDictionary<string, string>)>>([.. _all]);
        }

        public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    private sealed class FormatMoves : IFinishedFormatMoves
    {
        public FormatMoveCheck Result { get; set; }

        public Exception? Failure { get; set; }

        public List<string> Checked { get; } = [];

        public bool Owned { get; set; } = true;

        public Task<FormatMoveCheck> CheckAsync(string group, string id, CancellationToken cancellationToken)
        {
            Checked.Add(id);
            return Failure is { } failure ? Task.FromException<FormatMoveCheck>(failure) : Task.FromResult(Result);
        }

        public IReadOnlyList<string> EnrollmentRecordNames(string group) => ["dst:state", "dst:ctl", "dst:enrollment", "src:enrollment"];

        public Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken) => Task.FromResult(Owned);
    }
}