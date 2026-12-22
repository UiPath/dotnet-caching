using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The upkeep's look at an instance enrollment whose source has moved on, against fake record and key move readers.</summary>
public sealed class InstanceControlUpkeepDiagnosisTests
{
    private const string Group = "g1";

    private readonly Records _records = new();
    private readonly FormatMoves _format = new();
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly KeyMoveStateOptions _options = new();

    [Fact]
    public async Task An_initial_enrollment_with_a_source_record_above_it_is_a_conflict_that_names_the_source_identity()
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 5, "id");

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        (verdict, srcAhead).Should().Be((UpkeepVerdict.IdentityConflict, (9L, "km")));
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

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
        srcAhead.Should().BeNull();
    }

    [Fact]
    public async Task A_destination_record_above_an_initial_enrollment_and_a_source_record_without_an_ep_do_not_count()
    {
        _records.Add(RecordSide.Dst, 9, "km");
        _records.Add(RecordSide.Src, null, "km");

        var (verdict, _) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
    }

    [Fact]
    public async Task An_off_state_that_is_not_the_initial_enrollment_is_never_looked_at()
    {
        _records.Add(RecordSide.Src, 9, "km");

        var (verdict, _) = await Upkeep().CheckAsync(Group, InitialOff(5) with { NPop = 1 }, TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.NotApplicable);
        _records.Reads.Should().Be(0);
    }

    [Fact]
    public async Task A_record_above_a_rebuildable_state_is_a_conflict_whichever_side_holds_it()
    {
        var state = Copying(5);
        _records.Add(RecordSide.Src, 9, "km");
        var (sourceVerdict, _) = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Dst, 9, "km");
        var destination = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        sourceVerdict.Should().Be(UpkeepVerdict.IdentityConflict);
        destination.Should().Be((UpkeepVerdict.IdentityConflict, true));
    }

    [Fact]
    public async Task A_rebuildable_state_with_whole_records_is_healthy_and_one_with_a_low_or_incomplete_record_is_rebuilt()
    {
        var state = Copying(5);
        _records.Add(RecordSide.Src, 5, "id", complete: true);
        _records.Add(RecordSide.Dst, 5, "id", complete: true);
        var (healthyVerdict, healthySrcMissing) = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Src, 5, "id", complete: true);
        _records.Add(RecordSide.Dst, 4, "id", complete: true);
        var (lowVerdict, _) = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        _records.Clear();
        _records.Add(RecordSide.Src, 5, "id", complete: false);
        var (incompleteVerdict, _) = await Upkeep().CheckAsync(Group, state, TestContext.Current.CancellationToken);

        (healthyVerdict, healthySrcMissing).Should().Be((UpkeepVerdict.Healthy, false));
        lowVerdict.Should().Be(UpkeepVerdict.Rebuild);
        incompleteVerdict.Should().Be(UpkeepVerdict.Rebuild);
    }

    [Fact]
    public async Task A_finished_key_move_gives_the_advice_for_the_stale_and_the_key_move_identities()
    {
        _format.Result = FormatMoveCheck.Finished;

        var advice = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5, "old"), (9, "km"), TestContext.Current.CancellationToken);

        advice.Should().Contain("Group g1").And.Contain("ep 5, id old").And.Contain("ep 9, id km");
        _format.Checked.Should().Equal("km");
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

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        srcAhead.Should().BeNull();
    }

    [Theory]
    [InlineData(10L, "newer")]
    [InlineData(5L, "other")]
    public async Task A_destination_control_record_with_a_newer_or_conflicting_identity_leaves_the_conflict_plain(long ep, string id)
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, ep, id);

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        srcAhead.Should().BeNull();
    }

    [Fact]
    public async Task A_read_of_the_records_that_never_answers_is_given_up_after_the_retry_interval()
    {
        _records.Hang = new TaskCompletionSource();
        var look = Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);
        await _records.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));
        var (verdict, srcAhead) = await look.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        (verdict, srcAhead).Should().Be((UpkeepVerdict.NotApplicable, ((long, string)?)null));
    }

    [Fact]
    public async Task A_key_move_read_that_never_answers_is_given_up_after_the_retry_interval_and_gives_no_advice()
    {
        _format.Hang = new TaskCompletionSource<FormatMoveCheck>();
        var advice = Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), TestContext.Current.CancellationToken);
        await _format.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));

        (await advice.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken)).Should().BeNull();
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

        var withoutReader = await new InstanceControlUpkeep(_records, null!, null!, null!, _options, _time)
            .PriorStateAdviceAsync(Group, InitialOff(5), (9, "km"), ct);
        var withoutIdentity = await Upkeep().PriorStateAdviceAsync(Group, InitialOff(5), null, ct);
        var withoutInitial = await Upkeep().PriorStateAdviceAsync(Group, Copying(5), (9, "km"), ct);

        (withoutReader, withoutIdentity, withoutInitial).Should().Be(((string?)null, (string?)null, (string?)null));
        _format.Checked.Should().BeEmpty();
    }

    [Fact]
    public void The_advice_names_the_group_both_identities_and_the_guide_and_no_record_to_delete()
    {
        var advice = InstanceStateBeforeKeyMoveAdvice.Describe(Group, InitialOff(5, "old"), 9, "km");

        advice.Should().Contain("Group g1").And.Contain("ep 5, id old").And.Contain("ep 9, id km").And.Contain("may predate").And.Contain("docs/how-to/key-move.md")
            .And.NotContain("remove").And.NotContain("delete");
    }

    [Fact]
    public async Task A_read_of_the_records_that_fails_leaves_the_enrollment_as_it_was()
    {
        _records.Failure = new RedisTimeoutException(CommandFlags.None, "the destination timed out", CommandStatus.Sent);

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        (verdict, srcAhead).Should().Be((UpkeepVerdict.NotApplicable, ((long, string)?)null));
    }

    private static StateRecord InitialOff(long ep, string id = "id") =>
        FakeStateReader.Record(KeyMoveStates.Off, ep, id, direction: "none", nPop: 0) with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id),
            Values = new Dictionary<string, string> { [StateFields.FreshInstance] = id },
        };

    private static StateRecord Copying(long ep) => FakeStateReader.Record(KeyMoveStates.Copying, ep, nPop: 1);

    private InstanceControlUpkeep Upkeep() => new(_records, null!, null!, null!, _options, _time, null, _format);

    private sealed class Records : IRecordReader
    {
        private readonly List<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> _all = [];

        public int Reads { get; private set; }

        public Exception? Failure { get; set; }

        public TaskCompletionSource? Hang { get; set; }

        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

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

        public async Task<IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)>> ReadAllAsync(string group, CancellationToken cancellationToken)
        {
            Reads++;
            Started.TrySetResult();
            if (Hang is { } hang)
            {
                await hang.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            return Failure is { } failure ? throw failure : [.. _all];
        }

        public Task<IReadOnlyDictionary<string, string>> ReadSampledAsync(string group, ControlSample sample, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
    }

    private sealed class FormatMoves : IFinishedFormatMoves
    {
        public FormatMoveCheck Result { get; set; }

        public Exception? Failure { get; set; }

        public TaskCompletionSource<FormatMoveCheck>? Hang { get; set; }

        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> Checked { get; } = [];

        public Task<FormatMoveCheck> CheckAsync(string group, string id, CancellationToken cancellationToken)
        {
            Checked.Add(id);
            Started.TrySetResult();
            if (Hang is { } hang)
            {
                return hang.Task.WaitAsync(cancellationToken);
            }

            return Failure is { } failure ? Task.FromException<FormatMoveCheck>(failure) : Task.FromResult(Result);
        }
    }
}
