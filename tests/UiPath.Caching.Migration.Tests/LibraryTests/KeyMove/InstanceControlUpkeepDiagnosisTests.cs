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
    private readonly List<(string Group, string Code, string Detail)> _alerts = [];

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

    [Theory]
    [InlineData("state")]
    [InlineData("direction")]
    public async Task Destination_slots_that_differ_in_state_or_direction_leave_the_conflict_plain(string field)
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 5, "id", state: "S0", direction: "none");
        _records.Add(RecordSide.Dst, 5, "id", state: field == "state" ? "S1" : "S0", direction: field == "direction" ? "fwd" : "none");

        var (verdict, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        verdict.Should().Be(UpkeepVerdict.IdentityConflict);
        srcAhead.Should().BeNull("the destination's own slots disagree, as the nodes' sampler sees them");
    }

    [Fact]
    public async Task Destination_slots_that_agree_leave_the_source_identity_for_the_diagnosis()
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 5, "id", state: "S0", direction: "none");
        _records.Add(RecordSide.Dst, 5, "id", state: "S0", direction: "none");

        var (_, srcAhead) = await Upkeep().SourceAheadOfInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        srcAhead.Should().Be((9L, "km"));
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

    [Fact]
    public async Task A_look_that_finds_a_finished_key_move_raises_the_specialized_report_alone()
    {
        SourceAhead();

        await Diagnosing(_ => Task.FromResult<StateRecord?>(InitialOff(5))).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Should().Match<(string Group, string Code, string Detail)>(a => a.Group == Group && a.Code == "instance_state_before_key_move" && a.Detail.Contains("ep 9, id km"));
    }

    [Theory]
    [InlineData("pending")]
    [InlineData("uncertain")]
    public async Task An_acquisition_that_began_during_the_look_leaves_the_plain_conflict(string marker)
    {
        SourceAhead();
        var acquired = InitialOff(5) with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id", [marker == "pending" ? StateFields.PendToken : StateFields.PendUncertain] = marker == "pending" ? new string('a', 32) : "1" } };

        await Diagnosing(_ => Task.FromResult<StateRecord?>(acquired)).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
    }

    [Fact]
    public async Task An_enrollment_that_moved_on_during_the_look_raises_nothing()
    {
        SourceAhead();

        await Diagnosing(_ => Task.FromResult<StateRecord?>(InitialOff(5, "moved-on"))).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_look_at_a_state_that_holds_an_acquisition_from_the_start_still_reports_the_plain_conflict_and_reads_no_key_move()
    {
        SourceAhead();
        var acquiring = InitialOff(5) with { Values = new Dictionary<string, string> { [StateFields.FreshInstance] = "id", [StateFields.PendToken] = new string('a', 32) } };
        acquiring.HasInitialEnrollmentShape.Should().BeTrue();
        acquiring.IsInitialEnrollment.Should().BeFalse();

        await Diagnosing(_ => Task.FromResult<StateRecord?>(acquiring)).DiagnoseInitialAsync(Group, acquiring, TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
        _format.Checked.Should().BeEmpty();
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("redis")]
    public async Task A_final_reread_that_fails_leaves_the_plain_conflict_instead_of_dropping_it(string failure)
    {
        SourceAhead();
        Exception error = failure == "timeout" ? new TimeoutException("the destination timed out") : new RedisTimeoutException(CommandFlags.None, "the destination timed out", CommandStatus.Sent);

        await Diagnosing(_ => Task.FromException<StateRecord?>(error)).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("redis")]
    [InlineData("cancelled")]
    public async Task A_failed_alert_callback_stays_in_the_look_and_adds_no_plain_conflict(string failure)
    {
        SourceAhead();
        var codes = new List<string>();
        Action<string, string, string> sink = (_, code, _) =>
        {
            codes.Add(code);
            throw SinkFailure(failure);
        };
        var upkeep = new InstanceControlUpkeep(_records, null!, null!, null!, _options, _time, null, _format, sink, (_, _) => Task.FromResult<StateRecord?>(InitialOff(5)));

        await upkeep.DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        codes.Should().Equal("instance_state_before_key_move");
    }

    [Fact]
    public async Task A_cancellation_from_the_alert_callback_ends_the_look_when_the_upkeep_is_cancelled()
    {
        SourceAhead();
        using var stopped = new CancellationTokenSource();
        Action<string, string, string> sink = (_, _, _) =>
        {
            stopped.Cancel();
            stopped.Token.ThrowIfCancellationRequested();
        };
        var upkeep = new InstanceControlUpkeep(_records, null!, null!, null!, _options, _time, null, _format, sink, (_, _) => Task.FromResult<StateRecord?>(InitialOff(5)));

        var act = () => upkeep.DiagnoseInitialAsync(Group, InitialOff(5), stopped.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_failed_source_read_before_any_conflict_is_known_raises_nothing()
    {
        _records.Failure = new RedisTimeoutException(CommandFlags.None, "the source timed out", CommandStatus.Sent);

        await Diagnosing(_ => Task.FromResult<StateRecord?>(InitialOff(5))).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);

        _alerts.Should().BeEmpty();
    }

    [Fact]
    public async Task A_final_reread_that_never_answers_is_given_up_after_the_retry_interval_and_leaves_the_plain_conflict()
    {
        SourceAhead();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var look = Diagnosing(async token =>
        {
            started.TrySetResult();
            return await new TaskCompletionSource<StateRecord?>().Task.WaitAsync(token);
        }).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));
        await look.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Code.Should().Be("identity_conflict");
    }

    [Fact]
    public async Task The_whole_look_has_one_deadline_whichever_of_its_reads_use_it()
    {
        SourceAhead();
        _records.Hang = new TaskCompletionSource();
        _format.Hang = new TaskCompletionSource<FormatMoveCheck>();
        var look = Diagnosing(_ => Task.FromResult<StateRecord?>(InitialOff(5))).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);
        await _records.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        _time.Advance(_options.RetryInterval * 0.6);
        _records.Hang.SetResult();
        await _format.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _time.Advance(_options.RetryInterval * 0.6);
        await look.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _alerts.Should().ContainSingle().Which.Code.Should().Be("identity_conflict", "the key move read began late but the look has had its interval");
    }

    [Fact]
    public async Task A_look_whose_source_read_runs_out_of_time_before_any_conflict_is_known_raises_nothing()
    {
        SourceAhead();
        _records.Hang = new TaskCompletionSource();
        var look = Diagnosing(_ => Task.FromResult<StateRecord?>(InitialOff(5))).DiagnoseInitialAsync(Group, InitialOff(5), TestContext.Current.CancellationToken);
        await _records.Started.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _time.Advance(_options.RetryInterval + TimeSpan.FromMilliseconds(1));
        await look.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        _alerts.Should().BeEmpty();
    }

    private static Exception SinkFailure(string failure) => failure switch
    {
        "timeout" => new TimeoutException("the alert sink timed out"),
        "redis" => new RedisTimeoutException(CommandFlags.None, "the alert sink timed out", CommandStatus.Sent),
        _ => new OperationCanceledException("the alert sink gave up"),
    };

    private static StateRecord InitialOff(long ep, string id = "id") =>
        FakeStateReader.Record(KeyMoveStates.Off, ep, id, direction: "none", nPop: 0) with
        {
            Prev = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id),
            Values = new Dictionary<string, string> { [StateFields.FreshInstance] = id },
        };

    private static StateRecord Copying(long ep) => FakeStateReader.Record(KeyMoveStates.Copying, ep, nPop: 1);

    private InstanceControlUpkeep Upkeep() => new(_records, null!, null!, null!, _options, _time, null, _format);

    private InstanceControlUpkeep Diagnosing(Func<CancellationToken, Task<StateRecord?>> reread) =>
        new(_records, null!, null!, null!, _options, _time, null, _format, (group, code, detail) => _alerts.Add((group, code, detail)), (_, token) => reread(token));

    // A committed done record of a key move on the source, above the enrollment, that the key move reader finds finished.
    private void SourceAhead()
    {
        _records.Add(RecordSide.Src, 9, "km", done: true);
        _records.Add(RecordSide.Dst, 5, "id");
        _format.Result = FormatMoveCheck.Finished;
    }

    private sealed class Records : IRecordReader
    {
        private readonly List<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> _all = [];

        public int Reads { get; private set; }

        public Exception? Failure { get; set; }

        public TaskCompletionSource? Hang { get; set; }

        public TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Add(RecordSide side, long? ep, string id, bool complete = false, bool done = false, bool durable = true, string? state = null, string? direction = null)
        {
            var fields = new Dictionary<string, string> { [StateFields.Id] = id };
            if (state is not null)
            {
                fields[StateFields.State] = state;
            }

            if (direction is not null)
            {
                fields[StateFields.Direction] = direction;
            }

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
