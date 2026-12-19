using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The node's acknowledgement: only for a durable identity, only after the older units drained, and withdrawn by the monitor's own rules.
public class AckCoordinatorTests
{
    private const string Group = "g1";

    private readonly FakeStateReader _reader = new();
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly EpochGate _gate = new();
    private readonly GroupStateMonitor _monitor;
    private readonly AckCoordinator _acks;

    public AckCoordinatorTests()
    {
        _monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        _monitor.Register([new GroupRegistration(Group, false, true)]);
        _acks = new AckCoordinator(_monitor, _gate, new StageDriverOptions(), _time);
    }

    [Fact]
    public async Task A_node_acknowledges_the_durable_identity_when_no_unit_is_older()
    {
        _reader.State = FakeStateReader.Record("S1", 5);
        await _monitor.StepAsync(Group, CancellationToken.None);

        _acks.Tick(Group).Should().BeTrue();

        _monitor.AckedFor(Group).Should().Be(new AckedIdentity(5, "id", "S1", "fwd"));
    }

    [Fact]
    public async Task The_hook_sees_the_identity_acknowledged_not_a_later_read_that_is_not_durable()
    {
        var seen = new List<ActedState>();
        var acks = new AckCoordinator(_monitor, _gate, new StageDriverOptions(), _time, (_, acting) =>
        {
            seen.Add(acting);
            return true;
        });
        _reader.State = FakeStateReader.Record("S3", 6, "b", nPop: 1);
        await _monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group);

        _reader.State = FakeStateReader.Record("S4", 7, "c", nPop: 1, durable: false);
        await _monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group);

        seen.Select(a => (a.State, a.Id)).Should().Equal(("S3", "b"), ("S3", "b"));
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, false, true)]
    [InlineData(KeyMoveStates.Done, false, true)]
    [InlineData("S3", false, false)]
    [InlineData(KeyMoveStates.Off, true, false)]
    public async Task A_fresh_read_that_finds_the_state_gone_after_a_terminal_one_is_the_read_the_release_stands_on(string known, bool readFails, bool fresh)
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(known, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        var produced = monitor.RulesAndReadFor(Group).Reads;

        _reader.State = null;
        _reader.Fail = readFails;
        await monitor.StepAsync(Group, CancellationToken.None);

        var stamped = monitor.RulesAndReadFor(Group).Reads;
        (stamped > produced).Should().Be(fresh);
    }

    [Theory]
    [InlineData(false, 0, true)]
    [InlineData(false, 5, false)]
    [InlineData(true, 0, false)]
    [InlineData(false, 9, false)]
    public void An_absent_read_after_a_terminal_state_confirms_a_removed_group_only_with_a_source_probe_that_succeeded_and_shows_no_newer_epoch(bool probeFails, long sourceEpoch, bool confirmed)
    {
        var tracker = new GroupTracker(new GroupRegistration(Group, false, true, InstanceMove: true), _time);
        tracker.Read(FakeStateReader.Record(KeyMoveStates.Off, 5));
        tracker.Read(null);
        if (probeFails)
        {
            tracker.SourceProbeFailed(KeyMoveGateIds.SrcProbeUnsupported);
        }
        else
        {
            tracker.Probed(sourceEpoch == 0 ? null : new ControlSample(sourceEpoch, "x", KeyMoveStates.Off, "fwd", true));
        }

        GroupRuleEvaluator.IsAbsentAfterTerminal(tracker.View(), new KeyMoveStateOptions()).Should().Be(confirmed);
    }

    [Theory]
    [InlineData(4, "id", KeyMoveStates.Off, true)]
    [InlineData(5, "id", KeyMoveStates.Off, true)]
    [InlineData(5, "id", KeyMoveStates.Done, true)]
    [InlineData(5, "other", KeyMoveStates.Off, false)]
    [InlineData(5, "id", KeyMoveStates.Copying, false)]
    [InlineData(6, "id", KeyMoveStates.Off, false)]
    public void A_source_record_at_the_terminal_epoch_confirms_a_removal_only_as_the_same_identity_at_a_terminal_step(long epoch, string id, string state, bool confirmed)
    {
        var tracker = new GroupTracker(new GroupRegistration(Group, false, true, InstanceMove: true), _time);
        tracker.Read(FakeStateReader.Record(KeyMoveStates.Off, 5));
        tracker.Read(null);
        tracker.Probed(new ControlSample(epoch, id, state, "fwd", true));

        GroupRuleEvaluator.IsAbsentAfterTerminal(tracker.View(), new KeyMoveStateOptions()).Should().Be(confirmed);
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Done, true, true)]
    [InlineData(true, KeyMoveStates.Done, false, false)]
    [InlineData(false, KeyMoveStates.Done, true, false)]
    [InlineData(true, KeyMoveStates.Copying, true, false)]
    public void A_cached_format_check_counts_as_no_move_records_only_for_a_durable_done_sample_with_no_conflict(bool durable, string state, bool clean, bool noRecords)
    {
        var tracker = new GroupTracker(new GroupRegistration(Group, false, true, InstanceMove: true), _time);
        var sample = new ControlSample(7, "fm", state, "fwd", durable, Conflicting: !clean);
        tracker.Read(null);
        tracker.Probed(sample);
        tracker.FormatChecked(sample, FormatMoveCheck.Finished);

        GroupRuleEvaluator.Evaluate(tracker.View(), new KeyMoveStateOptions()).NoMoveRecords.Should().Be(noRecords);
    }

    [Fact]
    public void An_absent_read_after_a_terminal_state_confirms_nothing_while_the_merged_sample_holds_conflicting_records()
    {
        var tracker = new GroupTracker(new GroupRegistration(Group, false, true, InstanceMove: true), _time);
        tracker.Read(FakeStateReader.Record(KeyMoveStates.Off, 5));
        tracker.Read(null);
        tracker.Probed(new ControlSample(5, "x", KeyMoveStates.Off, "fwd", true, Conflicting: true));

        GroupRuleEvaluator.IsAbsentAfterTerminal(tracker.View(), new KeyMoveStateOptions()).Should().BeFalse();
    }

    [Fact]
    public async Task A_hook_that_returns_false_withholds_the_acknowledgement()
    {
        var acks = new AckCoordinator(_monitor, _gate, new StageDriverOptions(), _time, (_, _) => false);
        _reader.State = FakeStateReader.Record("S1", 5);
        await _monitor.StepAsync(Group, CancellationToken.None);

        acks.Tick(Group).Should().BeFalse();
        _monitor.AckedFor(Group).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_instance_group_with_no_move_record_on_either_instance_tells_the_node_while_one_that_could_not_be_read_does_not(bool listed)
    {
        var told = new List<string>();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, listed, InstanceMove: true)]);
        var acks = new AckCoordinator(monitor, _gate, new StageDriverOptions(), _time, null, (group, _) => told.Add(group));

        _reader.Fail = true;
        await monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group).Should().BeFalse();
        told.Should().BeEmpty("a state that could not be read is not a confirmed absence");

        _reader.Fail = false;
        _reader.State = null;
        await monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group).Should().BeFalse("there is no identity to acknowledge");

        told.Should().Equal(Group);
    }

    [Fact]
    public async Task An_earlier_read_cannot_release_a_group_whose_latest_read_finds_no_record_beside_a_newer_source_move()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        var confirmed = monitor.RulesAndReadFor(Group).Reads;
        confirmed.Should().BeGreaterThan(0, "the read that found the terminal state is what a release may stand on");

        _reader.State = null;
        _reader.Sample = new ControlSample(6, "new", KeyMoveStates.Copying, "fwd", true);
        await monitor.StepAsync(Group, CancellationToken.None);

        monitor.RulesAndReadFor(Group).Reads.Should().Be(0, "the latest read contradicts the terminal identity, so no older stamp may stand for a release");
    }

    [Fact]
    public async Task An_earlier_read_cannot_release_a_group_whose_latest_read_still_shows_the_record_beside_a_newer_non_durable_source_move()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        monitor.RulesAndReadFor(Group).Reads.Should().BeGreaterThan(0, "the read that found the terminal state is what a release may stand on");

        _reader.State = FakeStateReader.Record(KeyMoveStates.Copying, 6, "new", durable: false);
        _reader.Sample = new ControlSample(6, "new", KeyMoveStates.Copying, "fwd", false);
        await monitor.StepAsync(Group, CancellationToken.None);

        monitor.RulesAndReadFor(Group).Reads.Should().Be(0, "the latest snapshot shows a newer move, so the older read may not release the streams");
    }

    [Fact]
    public async Task A_non_durable_record_with_the_identity_of_the_terminal_state_confirms_no_release()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        monitor.RulesAndReadFor(Group).Reads.Should().BeGreaterThan(0);

        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5, durable: false);
        await monitor.StepAsync(Group, CancellationToken.None);

        monitor.RulesAndReadFor(Group).Reads.Should().Be(0, "a record that lost its commit marker is no terminal state, whatever its epoch and identity");
    }

    [Fact]
    public async Task A_release_waits_for_a_restart_s_own_control_sample_even_when_the_destination_record_is_unchanged()
    {
        var registrations = new[] { new GroupRegistration(Group, false, true, InstanceMove: true) };
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register(registrations);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        var before = monitor.RulesAndReadFor(Group).Reads;
        before.Should().BeGreaterThan(0);

        // The source now shows a newer move that the unchanged destination record does not.
        _reader.Sample = new ControlSample(6, "new", KeyMoveStates.Copying, "fwd", false);
        var samples = _reader.Samples;
        _reader.SampleTaken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        monitor.Start(registrations, CancellationToken.None);
        await _reader.SampleTaken.Task.WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);

        await monitor.StopAsync();

        _reader.Samples.Should().BeGreaterThan(samples, "the first read of a restart takes a sample of its own");
        monitor.RulesAndReadFor(Group).Reads.Should().Be(0, "the sample the earlier start kept shows no move, but the one taken now does");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_terminal_record_repeated_unchanged_releases_only_on_a_sample_taken_by_that_read(bool newerSourceMove)
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        var first = monitor.RulesAndReadFor(Group).Reads;
        first.Should().BeGreaterThan(0);

        // The destination repeats its old record, as after a failover, while the source may hold a newer move.
        _reader.Sample = newerSourceMove ? new ControlSample(6, "new", KeyMoveStates.Copying, "fwd", false) : null;
        var samples = _reader.Samples;
        await monitor.StepAsync(Group, CancellationToken.None);

        _reader.Samples.Should().BeGreaterThan(samples, "a record that would release is never read on a reused sample");
        var stamp = monitor.RulesAndReadFor(Group).Reads;
        if (newerSourceMove)
        {
            stamp.Should().Be(0, "the source shows a newer move, so the hold stays");
        }
        else
        {
            stamp.Should().Be(monitor.StateReads(Group), "the release stands on the sample that read took");
        }
    }

    [Fact]
    public async Task Once_a_terminal_identity_is_released_its_unchanged_record_reuses_the_sample_until_the_identity_changes_or_a_restart()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        var acks = new AckCoordinator(monitor, _gate, new StageDriverOptions(), _time, (_, _) => true);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);

        var pending = _reader.Samples;
        await monitor.StepAsync(Group, CancellationToken.None);
        _reader.Samples.Should().BeGreaterThan(pending, "while the release is pending, each read takes its own sample");

        acks.Tick(Group).Should().BeTrue("the release is applied on the sample of the latest read");
        var released = _reader.Samples;
        await monitor.StepAsync(Group, CancellationToken.None);
        await monitor.StepAsync(Group, CancellationToken.None);
        _reader.Samples.Should().Be(released, "after the release the unchanged record reuses the sample");

        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 6, "other");
        await monitor.StepAsync(Group, CancellationToken.None);
        _reader.Samples.Should().BeGreaterThan(released, "a new identity is sampled again");
    }

    [Fact]
    public async Task A_record_that_keeps_the_hold_may_still_reuse_its_sample()
    {
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Copying, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        var samples = _reader.Samples;

        await monitor.StepAsync(Group, CancellationToken.None);

        _reader.Samples.Should().Be(samples);
        monitor.RulesAndReadFor(Group).Reads.Should().Be(0, "a state that holds the streams releases nothing");
    }
    [Fact]
    public async Task A_release_is_not_made_while_a_read_is_under_way_and_stands_on_the_read_that_lands()
    {
        var applied = new List<long>();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, true, InstanceMove: true)]);
        var acks = new AckCoordinator(monitor, _gate, new StageDriverOptions(), _time, (_, acting) =>
        {
            applied.Add(acting.Reads);
            return true;
        });
        _reader.State = FakeStateReader.Record(KeyMoveStates.Off, 5);
        await monitor.StepAsync(Group, CancellationToken.None);
        _reader.State = null;
        await monitor.StepAsync(Group, CancellationToken.None);
        monitor.RulesAndReadFor(Group).Reads.Should().BeGreaterThan(0, "the group reads as removed");

        // A newer active move lands between that snapshot and the acknowledgement.
        _reader.Block = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _reader.State = FakeStateReader.Record(KeyMoveStates.Copying, 6, "new", durable: false);
        _reader.Sample = new ControlSample(6, "new", KeyMoveStates.Copying, "fwd", false);
        var read = monitor.StepAsync(Group, CancellationToken.None);

        acks.Tick(Group).Should().BeFalse("a read is under way, so nothing is released on the snapshot before it");
        applied.Should().BeEmpty();

        _reader.Block.SetResult();
        await read;
        acks.Tick(Group);

        applied.Should().OnlyContain(reads => reads == 0, "the newer read wins: no release stands on the older one");
    }

    [Fact]
    public async Task An_unlisted_instance_group_whose_destination_read_fails_after_an_absent_answer_is_not_released()
    {
        var told = new List<string>();
        var monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), _time);
        monitor.Register([new GroupRegistration(Group, false, false, InstanceMove: true)]);
        var acks = new AckCoordinator(monitor, _gate, new StageDriverOptions(), _time, null, (group, _) => told.Add(group));
        _reader.State = null;
        await monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group);
        told.Should().Equal(Group);
        told.Clear();

        _reader.Fail = true;
        await monitor.StepAsync(Group, CancellationToken.None);
        acks.Tick(Group).Should().BeFalse();

        told.Should().BeEmpty("the earlier answer is not a fresh, successful read");
    }

    [Fact]
    public async Task An_identity_at_dur_0_is_never_acknowledged()
    {
        _reader.State = FakeStateReader.Record("S1", 5, durable: false);
        await _monitor.StepAsync(Group, CancellationToken.None);

        _acks.Tick(Group).Should().BeFalse();
        _monitor.AckedFor(Group).Should().BeNull();
    }

    [Fact]
    public async Task The_ack_of_a_new_identity_waits_for_units_admitted_under_the_old_one_to_complete()
    {
        _reader.State = FakeStateReader.Record("S1", 5, "a");
        await _monitor.StepAsync(Group, CancellationToken.None);
        _acks.Tick(Group);
        var unit = _gate.Enter(Group)!;

        _reader.State = FakeStateReader.Record("S3", 6, "b", nPop: 1);
        await _monitor.StepAsync(Group, CancellationToken.None);

        _acks.Tick(Group).Should().BeFalse();
        _monitor.AckedFor(Group).Should().BeNull("the node withdraws the old ack and advertises <g>@0 until it has drained");

        unit.Dispose();

        _acks.Tick(Group).Should().BeTrue();
        _monitor.AckedFor(Group).Should().Be(new AckedIdentity(6, "b", "S3", "fwd"));
    }

    [Fact]
    public async Task A_unit_that_is_readmitted_under_the_new_identity_lets_the_node_acknowledge_it()
    {
        _reader.State = FakeStateReader.Record("S1", 5, "a");
        await _monitor.StepAsync(Group, CancellationToken.None);
        _acks.Tick(Group);
        var unit = _gate.Enter(Group)!;
        _reader.State = FakeStateReader.Record("S3", 6, "b", nPop: 1);
        await _monitor.StepAsync(Group, CancellationToken.None);
        _acks.Tick(Group).Should().BeFalse();

        unit.Readmit().Should().BeTrue();

        _acks.Tick(Group).Should().BeTrue();
        unit.Dispose();
    }

    [Fact]
    public async Task A_node_whose_snapshot_is_stale_advertises_no_identity_even_if_it_had_acknowledged_one()
    {
        _reader.State = FakeStateReader.Record("S1", 5);
        await _monitor.StepAsync(Group, CancellationToken.None);
        _acks.Tick(Group);

        _time.Advance(TimeSpan.FromSeconds(61));

        _monitor.AckedFor(Group).Should().BeNull();
    }

    [Fact]
    public void A_group_the_node_knows_nothing_about_has_no_ack()
    {
        _acks.Tick(Group).Should().BeFalse();
        _monitor.AckedFor(Group).Should().BeNull();
    }

    [Fact]
    public async Task The_ack_loop_acknowledges_on_its_own_ticks_and_stops_with_its_token()
    {
        _reader.State = FakeStateReader.Record("S1", 5);
        await _monitor.StepAsync(Group, CancellationToken.None);
        using var stop = new CancellationTokenSource();
        var loop = _acks.RunAsync([Group], stop.Token);

        await TimeSteps.ArmedAsync(_time);
        _monitor.AckedFor(Group).Should().NotBeNull();
        await stop.CancelAsync();

        await loop;
    }
}
