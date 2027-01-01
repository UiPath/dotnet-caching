using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;
using static UiPath.Caching.Tests.Broadcast.InMemoryStreamPort;

namespace UiPath.Caching.Tests.Broadcast;

/// <summary>The writer on an in-memory stream: each step waits for the operation it follows, not for time.</summary>
public sealed class RedisStreamSubjectWriterStreamTests : IDisposable
{
    // Far enough that only a signal, or the clock the test moves, lets a read go.
    private static readonly TimeSpan FarPoll = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan LivePoll = TimeSpan.FromMilliseconds(250);
    // Longer than the second between two rings of a test, so that the ring ends the wait and not the timer.
    private static readonly TimeSpan LiveWait = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan LiveIdle = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan Spacing = TimeSpan.FromMilliseconds(500);

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly CancellationTokenSource _stop = new();
    private readonly RedisStreamContext _context = new("topic", "field", "consumer", "group", new Uri("urn:self"), 100, TimeSpan.FromMilliseconds(50), false, true);
    private readonly InMemoryStreamPort _stream = new("group", "field");
    private readonly IRedisConnector _redis = Substitute.For<IRedisConnector>();
    private readonly Channel<ICacheEvent> _events = Channel.CreateUnbounded<ICacheEvent>();
    private readonly TaskCompletionSource _missed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly List<IDisposable> _disposables = [];
    private int _missedCount;
    private ObservedWaiter? _defaultWaiter;

    public RedisStreamSubjectWriterStreamTests() => _redis.Version.Returns(Version.Parse("7.0.0"));

    public void Dispose()
    {
        _stop.Cancel();
        foreach (var disposable in _disposables)
        {
            disposable.Dispose();
        }

        _stop.Dispose();
    }

    [Fact]
    public async Task Entries_added_are_dispatched_and_acknowledged()
    {
        var made = _stream.Hold(Op.CreateGroup);
        using var sut = Create();
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();

        var acknowledging = _stream.Hold(Op.Acknowledge);
        Add("a");

        (await _events.Reader.ReadAsync(_stop.Token).AsTask().WaitAsync(TestContext.Current.CancellationToken)).Should().NotBeNull();
        await Reached(acknowledging);
        acknowledging.Release();

        (await WaitUntil(() => _stream.Acknowledged.Length == 1)).Should().BeTrue();
        _stream.Acknowledged.Should().Equal("1-0");
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task An_entry_that_names_this_node_as_its_source_is_acknowledged_and_passed_without_a_decode(string version)
    {
        var scripts = version.StartsWith('7');
        _redis.Version.Returns(Version.Parse(version));
        _stream.HasCounts = scripts;
        var formatter = Formatter();
        using var sut = Create(formatter: formatter, context: _context with { EmitStreamReceivedEvent = false });
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        sut.MarkSubscribed();
        Add("own", "urn:self");
        Add("theirs", "urn:other");
        Add("old");

        (await Next()).Id.Should().Be("theirs", "another node's entry is decoded and dispatched");
        (await Next()).Id.Should().Be("old", "an entry without the field, a 3.0 node's, is decoded to tell whose it is");
        (await WaitUntil(() => _stream.AcknowledgedCount == 3)).Should().BeTrue();

        _stream.Acknowledged.Should().Equal(["1-0", "2-0", "3-0"], "the own entry is acknowledged like any other");
        _stream.LastDelivered.Should().Be("3-0");
        formatter.Received(2).Decode(Arg.Any<ReadOnlyMemory<byte>>());
        formatter.DidNotReceive().Decode(Arg.Is<ReadOnlyMemory<byte>>(body => Decoded(body, "own")));
        (_stream.ScriptReads > 0).Should().Be(scripts, "the script read and the read sent behind the check both skip the own entry");
    }

    [Fact]
    public async Task An_own_entry_without_the_source_field_is_decoded_then_dropped()
    {
        var formatter = Formatter();
        using var sut = Create(formatter: formatter, context: _context with { EmitStreamReceivedEvent = false });
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("own");
        Add("theirs");

        (await Next()).Id.Should().Be("theirs", "the own entry, written by a 3.0 node, is found by its decoded source and dropped");
        (await WaitUntil(() => _stream.AcknowledgedCount == 2)).Should().BeTrue();

        formatter.Received(1).Decode(Arg.Is<ReadOnlyMemory<byte>>(body => Decoded(body, "own")));
        _stream.LastDelivered.Should().Be("2-0");
        _events.Reader.TryRead(out _).Should().BeFalse();
    }

    [Fact]
    public async Task An_own_entry_whose_source_differs_in_case_is_dropped_once_decoded()
    {
        var formatter = Formatter();
        using var sut = Create(formatter: formatter, context: _context with { EmitStreamReceivedEvent = false });
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("OWN", "urn:SELF");

        (await WaitUntil(() => _stream.AcknowledgedCount == 1)).Should().BeTrue();

        formatter.Received(1).Decode(Arg.Any<ReadOnlyMemory<byte>>());
        _events.Reader.TryRead(out _).Should().BeFalse("the field is not this node's byte for byte, so the decoded source decides, case-insensitively as before");
    }

    [Fact]
    public async Task With_the_receipt_diagnostic_on_an_own_entry_is_decoded_so_its_receipt_names_the_event()
    {
        var formatter = Formatter();
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        using var sut = Create(formatter: formatter, telemetry: telemetry, context: _context with { EmitStreamReceivedEvent = true });
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("own", "urn:self");

        (await WaitUntil(() => _stream.AcknowledgedCount == 1)).Should().BeTrue();

        formatter.Received(1).Decode(Arg.Any<ReadOnlyMemory<byte>>());
        _events.Reader.TryRead(out _).Should().BeFalse();
        telemetry.Received(1).TrackEvent("Caching.RedisStreamSubjectWriter.DispatchEventsAsync.EventReceived", Arg.Any<TelemetryTags<string>>(), Arg.Any<TelemetryTags<double>>());
    }

    [Fact]
    public async Task A_server_below_7_is_read_without_the_script()
    {
        _redis.Version.Returns(Version.Parse("6.2.0"));
        using var sut = Create();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        sut.MarkSubscribed();
        Add("a");

        (await _events.Reader.ReadAsync(_stop.Token).AsTask().WaitAsync(TestContext.Current.CancellationToken)).Should().NotBeNull();
        _stream.ScriptReads.Should().Be(0);
        _stream.Calls(Op.Read).Should().BeGreaterThan(0);
    }

    [Fact]
    public async Task A_server_at_7_is_read_with_the_script()
    {
        using var sut = Create();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        sut.MarkSubscribed();
        Add("a");

        (await _events.Reader.ReadAsync(_stop.Token).AsTask().WaitAsync(TestContext.Current.CancellationToken)).Should().NotBeNull();
        _stream.ScriptReads.Should().BeGreaterThan(0);
    }

    [Fact]
    public async Task Below_7_entries_trimmed_before_a_read_within_the_poll_interval_are_reported_on_that_read()
    {
        var (_, waiter) = await StartBelow7Async();

        // The check found nothing; e1..e5 are added and trimmed to e4, e5 before the doorbell's read, within the poll interval.
        var reading = _stream.Hold(Op.Read);
        waiter.Signal();
        await Reached(reading);
        for (var i = 1; i <= 5; i++)
        {
            Add($"e{i}");
        }

        _stream.Trim(3);
        reading.Release();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        (await Next()).Should().NotBeNull("the read behind the check delivers what is left");
        (await Next()).Should().NotBeNull();
        _stream.Calls(Op.Groups).Should().Be(1, "the gap shows against the position this node knows, without asking the server for it");
        _stream.Calls(Op.Info).Should().Be(2, "the check went with the read");
    }

    [Fact]
    public async Task Below_7_the_group_position_is_asked_of_the_server_once_a_poll_interval()
    {
        var (_, waiter) = await StartBelow7Async();

        for (var i = 1; i <= 3; i++)
        {
            var reading = _stream.Hold(Op.Read);
            Add($"e{i}");
            waiter.Signal();
            await Reached(reading);
            reading.Release();
            (await Next()).Should().NotBeNull();
        }

        _stream.Calls(Op.Groups).Should().Be(1, "within a poll interval of the last check the reads are checked against the position this node knows");
        _stream.Calls(Op.Info).Should().Be(4, "every read is checked against the stream");

        _clock.Advance(FarPoll);
        var due = _stream.Hold(Op.Read);
        Add("e4");
        waiter.Signal();
        await Reached(due);
        due.Release();

        (await Next()).Should().NotBeNull();
        _stream.Calls(Op.Groups).Should().Be(2, "a poll interval after the last check the position is taken from the server again");
    }

    [Fact]
    public async Task Below_7_a_group_dropped_between_two_position_checks_is_reported_and_made_again_with_a_check_of_its_own()
    {
        var (_, waiter) = await StartBelow7Async();

        var recreating = _stream.Hold(Op.CreateGroup);
        _stream.DropGroup();
        waiter.Signal();
        await Reached(recreating);
        recreating.Release();
        _defaultWaiter?.Signal();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        _stream.Calls(Op.CreateGroup).Should().Be(2);

        // The pending read, then the new group's first read: it takes its position from the server, however recent the last check.
        var pending = _stream.Hold(Op.Read);
        var checking = _stream.Hold(Op.Read);
        waiter.Signal();
        await Reached(pending);
        pending.Release();
        await Reached(checking);
        checking.Release();
        await checking.Completed.WaitAsync(TestContext.Current.CancellationToken);

        _stream.Calls(Op.Groups).Should().Be(2);
    }

    [Fact]
    public async Task Below_7_a_trim_past_a_group_another_actor_moved_is_reported_against_the_position_this_node_knows()
    {
        var (_, waiter) = await StartBelow7Async();

        // Another actor moves the group to the head past e1..e3, then a trim removes them: against the server's position nothing is past it.
        var reading = _stream.Hold(Op.Read);
        for (var i = 1; i <= 3; i++)
        {
            Add($"e{i}");
        }

        _stream.MoveGroupToHead();
        _stream.Trim(3);
        waiter.Signal();
        await Reached(reading);
        reading.Release();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        _stream.Calls(Op.Groups).Should().Be(1, "the server's position would have hidden the entries it skipped");
    }

    [Fact]
    public async Task Below_7_a_denied_check_reports_a_loss_once_and_the_read_behind_it_still_delivers()
    {
        var (_, waiter) = await StartBelow7Async();
        _stream.FailWith(Op.Info, new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'xinfo|stream' command"));

        var reading = _stream.Hold(Op.Read);
        Add("e1");
        waiter.Signal();
        await Reached(reading);
        reading.Release();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        (await Next()).Should().NotBeNull("the read sent with the denied check still delivers");

        var next = _stream.Hold(Op.Read);
        Add("e2");
        waiter.Signal();
        await Reached(next);
        next.Release();

        (await Next()).Should().NotBeNull();
        _stream.Calls(Op.Info).Should().Be(2, "a check denied is not sent again");
    }

    [Fact]
    public async Task A_group_lost_while_in_use_is_recreated_where_it_left_off_and_reported_once()
    {
        var made = _stream.Hold(Op.CreateGroup);
        using var sut = Create(formatter: Formatter());
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();

        // Subscribed once the group is known, so the first create is not a loss.
        var acknowledging = _stream.Hold(Op.Acknowledge);
        Add("a");
        await Reached(acknowledging);
        sut.MarkSubscribed();
        acknowledging.Release();
        (await Next()).Id.Should().Be("a");

        // "b" lands between the loss and the group made again, on the stream that still holds "a".
        var recreating = _stream.Hold(Op.CreateGroup);
        _stream.DropGroup();
        Add("b");
        await Reached(recreating);
        recreating.Release();
        _defaultWaiter?.Signal();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        (await Next()).Id.Should().Be("b", "from the last read, so what came since is replayed, not skipped");
        (await WaitUntil(() => _stream.AcknowledgedCount == 2)).Should().BeTrue();
        _events.Reader.TryRead(out _).Should().BeFalse("the stream still holds the entry last read, so the group is not made at 0-0 and nothing before it is read again");
        _stream.Calls(Op.CreateGroup).Should().Be(2);
        _stream.Calls(Op.Range).Should().Be(1, "the entry last read is looked up once, when the group is made again");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_group_made_at_the_start_by_a_create_whose_reply_was_lost_does_not_take_the_first_entry_for_a_trim(bool retryFindsIt)
    {
        _redis.Version.Returns(Version.Parse("6.2.0"));
        _stream.HasCounts = false;
        var made = _stream.Hold(Op.CreateGroup);
        using var sut = Create(formatter: Formatter());
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        sut.MarkSubscribed();
        Add("a");
        (await Next()).Id.Should().Be("a");

        // The stream is made anew, and the create at 0-0 runs on the server but its reply is lost. A subscriber joins
        // meanwhile, so the next read checks the group, which sits at 0-0 below the new stream's first entry.
        var recreating = _stream.Hold(Op.CreateGroup);
        _stream.Delete();
        Add("a2");
        await Reached(recreating);
        // Counted from here: the fake has no head, so the first group's first entry may have been taken for a trim already.
        var reported = Volatile.Read(ref _missedCount);
        sut.MarkSubscribed();
        _stream.LoseNextReply(Op.CreateGroup);
        var read = retryFindsIt ? _stream.Hold(Op.Read) : null;
        recreating.Release();
        _defaultWaiter?.Signal();
        if (read is not null)
        {
            // As in the head path's test: the read still answers NOGROUP, so a retry finds the group.
            await Reached(read);
            read.Fail(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOGROUP No such key or consumer group"));
        }

        (await Next()).Id.Should().Be("a2");
        Add("b");
        (await Next()).Id.Should().Be("b");
        _stream.Calls(Op.CreateGroup).Should().Be(retryFindsIt ? 3 : 2);
        Volatile.Read(ref _missedCount).Should().Be(reported + 1, "the replacement is reported once, and the group is the one this node made at 0-0, whose first entry Redis 6 cannot tell from a trim");
    }

    [Theory]
    [InlineData("7.0.0", false)]
    [InlineData("7.0.0", true)]
    [InlineData("6.2.0", false)]
    public async Task A_stream_replaced_under_the_group_is_read_from_its_start_though_its_ids_do_not_pass_the_last_one_read(string version, bool autoAck)
    {
        _redis.Version.Returns(Version.Parse(version));
        _stream.HasCounts = version.StartsWith('7');
        var made = _stream.Hold(Op.CreateGroup);
        using var sut = Create(formatter: Formatter(), context: _context with { AutoAck = autoAck });
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        sut.MarkSubscribed();
        Add("a");
        (await Next()).Id.Should().Be("a");

        // Deleted, then made anew by another node's add in the same millisecond: its first entry has the id of the one last read.
        var recreating = _stream.Hold(Op.CreateGroup);
        _stream.Delete();
        Add("a2");
        await Reached(recreating);
        recreating.Release();
        _defaultWaiter?.Signal();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        (await Next()).Id.Should().Be("a2", "a group made again where the old stream was read would never be delivered the new stream's first entries");
        Add("b");
        (await Next()).Id.Should().Be("b");
        _stream.Calls(Op.CreateGroup).Should().Be(2);
        _stream.Calls(Op.Range).Should().Be(1);
    }

    [Fact]
    public async Task Entries_trimmed_before_the_group_read_them_are_reported()
    {
        var made = _stream.Hold(Op.CreateGroup);
        using var sut = Create();
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();

        // Subscribed once the group is known, so the first create is not a loss.
        var acknowledging = _stream.Hold(Op.Acknowledge);
        Add("a");
        await Reached(acknowledging);
        sut.MarkSubscribed();
        acknowledging.Release();

        // The next read starts after these: the stream it checks has lost 2-0 undelivered.
        var reading = _stream.Hold(Op.Read);
        _defaultWaiter?.Signal();
        await Reached(reading);
        Add("b");
        Add("c");
        _stream.Trim(2);
        reading.Release();

        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task Entries_trimmed_before_the_first_read_of_a_group_made_again_are_reported_to_one_that_joined_before()
    {
        using var sut = Create();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        var acknowledging = _stream.Hold(Op.Acknowledge);
        Add("a");
        await Reached(acknowledging);
        sut.MarkSubscribed();
        acknowledging.Release();

        _stream.DropGroup();
        _defaultWaiter?.Signal();
        await _missed.Task.WaitAsync(TestContext.Current.CancellationToken);
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();

        // The group made again has read nothing: 2-0 goes before its first read. The one subscriber has not joined again.
        var reading = _stream.Hold(Op.Read);
        _defaultWaiter?.Signal();
        await Reached(reading);
        Add("b");
        Add("c");
        _stream.Trim(2);
        reading.Release();
        (await WaitUntil(() => _stream.AcknowledgedCount == 2)).Should().BeTrue();
        // A read after it: the one that acknowledged is done with its check.
        var next = _stream.Hold(Op.Read);
        _defaultWaiter?.Signal();
        await Reached(next);
        next.Release();

        Volatile.Read(ref _missedCount).Should().Be(2);
    }

    [Fact]
    public async Task A_recovery_while_a_read_is_in_flight_is_neither_waited_out_nor_counted()
    {
        _stream.FailWith(Op.Read, new RedisException("down"));
        var waiter = Track(new ObservedWaiter(new SignalingFetchWaiter(TimeSpan.FromSeconds(5), timeProvider: _clock)));
        var read = _stream.Hold(Op.Read);
        using var sut = Create(waiter, TimeSpan.FromSeconds(5));

        for (var i = 1; i <= 8; i++)
        {
            await Reached(read);
            var failing = read;
            read = _stream.Hold(Op.Read);
            if (i == 4)
            {
                // The fourth failure would have been the first to back off, had the outage's streak gone on.
                _redis.OnConnectionRestored += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
            }

            failing.Release();
            // The recovery's ring is still pending and ends the first wait of the new streak, so a ring of the test's would end the second.
            if (i is not 4 and not 5 and not 8)
            {
                waiter.Signal();
            }
        }

        // Three failures of the new streak went at the poll's pace; the fourth backs off, and a ring does not end that.
        await waiter.LongWait();
        waiter.Signal();
        await waiter.LongWait();
        read.Reached.IsCompleted.Should().BeFalse("the ring woke the wait, and the backoff went back to waiting");
        waiter.LongWaits.Should().Equal([7, 8], "the backoff began on the seventh wait and the ring made it wait again");
    }

    [Fact]
    public async Task A_recovery_landing_after_the_check_but_before_the_count_still_ends_the_wait_and_starts_a_new_streak()
    {
        _stream.FailWith(Op.Read, new RedisException("down"));
        var waiter = Track(new ObservedWaiter(new SignalingFetchWaiter(TimeSpan.FromSeconds(5), timeProvider: _clock)));
        // The writer calls the waiter after it counted the failure: the recovery lands past the check and the count.
        waiter.BeforeWait = (ordinal, _) =>
        {
            if (ordinal == 4)
            {
                _redis.OnConnectionRestored += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
            }
        };
        var read = _stream.Hold(Op.Read);
        using var sut = Create(waiter, TimeSpan.FromSeconds(5));

        for (var i = 1; i <= 8; i++)
        {
            // The fourth failure's backoff ends with no ring of the test's; the next read is reached all the same.
            await Reached(read);
            var failing = read;
            read = _stream.Hold(Op.Read);
            failing.Release();
            if (i is not 4 and not 8)
            {
                waiter.Signal();
            }
        }

        // The new streak went at the poll's pace for three failures; its fourth, the eighth wait, is the next to back off.
        await waiter.LongWait();
        await waiter.LongWait();
        waiter.LongWaits.Should().Equal(4, 8);
        read.Reached.IsCompleted.Should().BeFalse("the new streak's fourth failure backs off");
    }

    [Fact]
    public async Task A_recovery_during_a_backoff_ends_it()
    {
        _stream.FailWith(Op.Read, new RedisException("down"));
        var waiter = Track(new ObservedWaiter(new SignalingFetchWaiter(TimeSpan.FromSeconds(5), timeProvider: _clock)));
        var read = _stream.Hold(Op.Read);
        using var sut = Create(waiter, TimeSpan.FromSeconds(5));

        for (var i = 1; i <= 4; i++)
        {
            await Reached(read);
            var failing = read;
            read = _stream.Hold(Op.Read);
            failing.Release();
            if (i < 4)
            {
                waiter.Signal();
            }
        }

        await waiter.LongWait();
        read.Reached.IsCompleted.Should().BeFalse("the fourth failure backs off");
        waiter.LongWaits.Should().Equal(4);

        _redis.OnConnectionRestored += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
        await Reached(read);
    }

    [Fact]
    public async Task Doorbells_inside_the_least_time_between_reads_cause_one_read_at_its_end()
    {
        var (_, bell, reader) = await StartSpacedAsync();
        var reads = _stream.Calls(Op.Read);
        for (var i = 0; i < 10; i++)
        {
            Add($"{i}", "urn:other");
            bell.Ring();
        }

        await HeldForAsync(Spacing);
        _clock.Advance(Spacing - TimeSpan.FromMilliseconds(1));
        _stream.Calls(Op.Read).Should().Be(reads, "the least time has not passed");
        var idle = reader.NextIdleAsync();
        _clock.Advance(TimeSpan.FromMilliseconds(1));
        await idle;

        _stream.Calls(Op.Read).Should().Be(reads + 1);
        _stream.AcknowledgedCount.Should().Be(10, "the one read takes every entry");
    }

    [Fact]
    public async Task The_least_time_counts_from_the_start_of_the_read_before()
    {
        var (_, bell, reader) = await StartSpacedAsync();
        var slow = _stream.Hold(Op.Read);
        var read = reader.ReadAsync();
        await Reached(slow);
        _clock.Advance(TimeSpan.FromMilliseconds(200));
        slow.Release();
        await read;

        bell.Ring();

        await HeldForAsync(Spacing - TimeSpan.FromMilliseconds(200));
    }

    [Fact]
    public async Task A_full_batch_is_read_on_at_once_despite_the_least_time()
    {
        var (_, bell, reader) = await StartSpacedAsync();
        _clock.Advance(Spacing);
        var reads = _stream.Calls(Op.Read);
        for (var i = 0; i < 150; i++)
        {
            Add($"{i}", "urn:other");
        }

        var idle = reader.NextIdleAsync();
        bell.Ring();
        await idle;

        _stream.Calls(Op.Read).Should().Be(reads + 2, "the clock did not move after the full batch of 100");
        _stream.AcknowledgedCount.Should().Be(150);
    }

    [Fact]
    public async Task A_recovery_reads_at_once_though_a_doorbell_is_held()
    {
        var (_, bell, reader) = await StartSpacedAsync();
        var reads = _stream.Calls(Op.Read);
        bell.Ring();
        await HeldForAsync(Spacing);

        var idle = reader.NextIdleAsync();
        _redis.OnConnectionRestored += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
        await idle;

        _stream.Calls(Op.Read).Should().Be(reads + 1);
    }

    [Fact]
    public async Task A_disposed_reader_ends_though_a_doorbell_is_held()
    {
        var (sut, bell, _) = await StartSpacedAsync();
        bell.Ring();
        await HeldForAsync(Spacing);

        sut.Dispose();

        await sut.FetchTask.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task While_the_doorbell_is_live_a_busy_stream_is_asked_for_the_group_position_once_an_idle_interval(string version)
    {
        var (_, bell, reader) = await StartLiveAsync(version);

        for (var interval = 0; interval < 2; interval++)
        {
            var asked = _stream.Calls(Op.Groups);
            var reads = reader.Reads;
            await ReadEachSecondAsync(bell, reader, 4);
            (reader.Reads - reads).Should().BeGreaterThanOrEqualTo(4);
            _stream.Calls(Op.Groups).Should().Be(asked, "the reads within the idle interval of the last check compare the stream with the position this node knows");

            await ReadEachSecondAsync(bell, reader, 1);
            _stream.Calls(Op.Groups).Should().Be(asked + 1, "the idle interval has passed");
        }

        Volatile.Read(ref _missedCount).Should().Be(0);
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task While_the_doorbell_is_live_a_reconnect_takes_the_group_position_from_the_server_at_once(string version)
    {
        var (_, bell, reader) = await StartLiveAsync(version);
        await ReadEachSecondAsync(bell, reader, 1);
        var asked = _stream.Calls(Op.Groups);

        _redis.OnConnectionRestored += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
        await reader.ReadAsync();

        _stream.Calls(Op.Groups).Should().Be(asked + 1);
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task While_the_doorbell_is_live_a_full_batch_takes_the_group_position_from_the_server_at_once(string version)
    {
        var (_, bell, reader) = await StartLiveAsync(version);
        await ReadEachSecondAsync(bell, reader, 1);
        var asked = _stream.Calls(Op.Groups);

        for (var i = 0; i < _context.PollBatchSize; i++)
        {
            Add($"e{i}");
        }

        await reader.ReadAsync();

        _stream.Calls(Op.Groups).Should().Be(asked + 1, "the read behind a full batch is not known to start at the head");
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task A_doorbell_that_goes_down_brings_the_check_of_the_group_position_back_to_the_poll_interval(string version)
    {
        var (_, bell, reader) = await StartLiveAsync(version);
        await ReadEachSecondAsync(bell, reader, 1);
        var asked = _stream.Calls(Op.Groups);

        bell.SetNotifyLive(false);
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked + 1, "the poll interval since the last check has long passed");

        _clock.Advance(LivePoll);
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked + 2);
    }

    [Fact]
    public async Task A_live_doorbell_that_misses_entries_brings_the_check_of_the_group_position_back_to_the_poll_interval()
    {
        var (_, bell, reader) = await StartLiveAsync("7.0.0");

        // Each wait runs out onto an entry that nothing announced.
        for (var miss = 0; miss < 2; miss++)
        {
            var next = reader.NextIdleAsync();
            Add("silent");
            _clock.Advance(LiveWait);
            await next;
        }

        bell.Shortened.Should().BeTrue();
        var asked = _stream.Calls(Op.Groups);
        _clock.Advance(LivePoll);
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked + 1);
    }

    [Theory]
    [InlineData("7.0.0")]
    [InlineData("6.2.0")]
    public async Task An_unread_entry_trimmed_between_two_checks_of_the_group_position_is_reported(string version)
    {
        var (_, bell, reader) = await StartLiveAsync(version);
        await ReadEachSecondAsync(bell, reader, 1);
        var asked = _stream.Calls(Op.Groups);

        // Held, so that no read lands between the adds and the trim.
        var reading = _stream.Hold(Op.Read);
        var read = reader.ReadAsync();
        await Reached(reading);
        for (var i = 1; i <= 5; i++)
        {
            Add($"e{i}");
        }

        _stream.Trim(5);
        Add("e6");
        reading.Release();
        await read;
        Volatile.Read(ref _missedCount).Should().Be(1);
        _stream.Calls(Op.Groups).Should().Be(asked, "the check against the stream alone found it");

        await ReadEachSecondAsync(bell, reader, 6);
        _stream.Calls(Op.Groups).Should().BeGreaterThan(asked);
        Volatile.Read(ref _missedCount).Should().Be(1, "the check of the group position does not tell the same loss again");
    }

    [Theory]
    [InlineData(null)]
    [InlineData(100)]
    [InlineData(250)]
    public async Task With_no_longer_interval_a_live_doorbell_keeps_the_check_of_the_group_position_on_the_poll_interval(int? checkMilliseconds)
    {
        var (_, _, reader) = await StartLiveAsync("7.0.0", checkMilliseconds is { } ms ? TimeSpan.FromMilliseconds(ms) : null);
        var asked = _stream.Calls(Op.Groups);

        _clock.Advance(LivePoll - TimeSpan.FromMilliseconds(1));
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked);

        _clock.Advance(TimeSpan.FromMilliseconds(1));
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked + 1);
    }

    [Theory]
    [InlineData("6.2.0")]
    [InlineData("7.0.0")]
    public async Task Without_a_doorbell_every_poll_takes_the_group_position_from_the_server_also_after_the_shortest_wait(string version)
    {
        _redis.Version.Returns(Version.Parse(version));
        _stream.HasCounts = version.StartsWith('7');
        var reader = new ObservedFetchWaiter(new SignalingFetchWaiter(LivePoll, timeProvider: _clock, spread: new Drawn(1.0)));
        _disposables.Add(reader);
        _disposables.Add(Create(reader, LivePoll));
        await reader.ReadAsync();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("a");
        await reader.ReadAsync();
        await reader.ReadAsync();
        var asked = _stream.Calls(Op.Groups);

        for (var poll = 1; poll <= 3; poll++)
        {
            await PollAsync(reader, LivePoll * 0.8);
            _stream.Calls(Op.Groups).Should().Be(asked + poll, "a poll that does not ask can move the group past a loss");
        }
    }

    [Fact]
    public async Task With_a_live_doorbell_a_poll_at_the_idle_interval_asks_for_the_group_position_after_the_shortest_wait_and_a_ring_does_not()
    {
        _redis.Version.Returns(Version.Parse("7.0.0"));
        _stream.HasCounts = true;
        var bell = new SignalingFetchWaiter(LivePoll, TimeSpan.FromSeconds(1), _clock, LiveIdle, spread: new Drawn(1.0));
        bell.SetNotifyLive(true);
        var reader = new ObservedFetchWaiter(bell);
        _disposables.Add(reader);
        _disposables.Add(Create(reader, LivePoll, context: _context with { PositionCheckInterval = LiveIdle }));
        await reader.ReadAsync();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("a");
        await reader.ReadAsync();
        await reader.ReadAsync();
        // The back-off of an idle stream, up to the idle interval.
        await PollAsync(reader, TimeSpan.FromSeconds(0.8));
        await PollAsync(reader, TimeSpan.FromSeconds(1.6));
        await PollAsync(reader, TimeSpan.FromSeconds(3.2));
        await PollAsync(reader, LiveIdle * 0.8);
        var asked = _stream.Calls(Op.Groups);

        for (var poll = 1; poll <= 3; poll++)
        {
            await PollAsync(reader, LiveIdle * 0.8);
            _stream.Calls(Op.Groups).Should().Be(asked + poll, "a poll that does not ask can move the group past a loss");
        }

        asked = _stream.Calls(Op.Groups);
        for (var ring = 1; ring <= 7; ring++)
        {
            _clock.Advance(TimeSpan.FromSeconds(0.7));
            bell.Ring();
            await reader.ReadAsync();
        }

        _stream.Calls(Op.Groups).Should().Be(asked, "4.9 s after the last check, the reads of a busy stream do not ask yet");
    }

    private static Task Reached(Held held) => held.Reached.WaitAsync(TestContext.Current.CancellationToken);

    /// <summary>Decodes a payload to an event with the payload as its id, from this node for <c>own</c>, from <c>urn:SELF</c> for <c>OWN</c>, and from another node otherwise.</summary>
    private static IEventFormatterProxy<ICacheEvent> Formatter()
    {
        var formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
        formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>()).Returns(call =>
        {
            var text = Encoding.UTF8.GetString(call.Arg<ReadOnlyMemory<byte>>().Span);
            var source = text switch
            {
                "own" => "urn:self",
                "OWN" => "urn:SELF",
                _ => "urn:other",
            };
            return new TestCacheEvent { Id = text, Valid = true, Source = new Uri(source) };
        });
        return formatter;
    }

    private static bool Decoded(ReadOnlyMemory<byte> body, string payload) => Encoding.UTF8.GetString(body.Span) == payload;

    private async Task PollAsync(ObservedFetchWaiter reader, TimeSpan wait)
    {
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(wait));
        var reads = reader.Reads;
        _clock.Advance(wait);
        await _clock.WhenTimerAsync(() => reader.Reads > reads && _clock.HasTimers);
    }

    private async Task<bool> WaitUntil(Func<bool> condition)
    {
        await _stream.WhenAsync(condition);
        return condition();
    }

    private void Add(string payload, string? source = null)
    {
        _stream.Add(payload, source);
        _defaultWaiter?.Signal();
    }

    private Task<ICacheEvent> Next() => _events.Reader.ReadAsync(_stop.Token).AsTask().WaitAsync(TestContext.Current.CancellationToken);

    private ObservedWaiter Track(ObservedWaiter waiter)
    {
        _disposables.Add(waiter);
        return waiter;
    }

    /// <summary>A server below 7.0 with "a" (1-0) in the stream before the reader makes its group at the head; subscribed, read once, and waiting with the poll far away, so each later read is a signal's unless the clock is moved.</summary>
    private async Task<(RedisStreamSubjectWriter<ICacheEvent> Sut, ObservedWaiter Waiter)> StartBelow7Async()
    {
        _redis.Version.Returns(Version.Parse("6.2.0"));
        _stream.HasCounts = false;
        Add("a");
        var waiter = Track(new ObservedWaiter(new SignalingFetchWaiter(FarPoll, timeProvider: _clock)));
        var first = _stream.Hold(Op.Read);
        var made = _stream.Hold(Op.CreateGroup);
        var sut = Create(waiter, FarPoll);
        _disposables.Add(sut);
        await Reached(first);
        first.Release();
        await Reached(made);
        made.Release();
        _defaultWaiter?.Signal();

        // Subscribed once the reader knows the group, so the create is not a loss; the pending read comes before the checked one.
        var pending = _stream.Hold(Op.Read);
        var checking = _stream.Hold(Op.Read);
        waiter.Signal();
        await Reached(pending);
        sut.MarkSubscribed();
        pending.Release();
        await Reached(checking);
        checking.Release();
        // Run before the test changes the stream, or the check would take the changed state for the group's own.
        await checking.Completed.WaitAsync(TestContext.Current.CancellationToken);
        _stream.Calls(Op.Groups).Should().Be(1, "the first read in use takes the group's position from the server");
        return (sut, waiter);
    }

    /// <summary>A reader with a live doorbell and <see cref="Spacing"/> between two reads, waiting at the head after a read that began now.</summary>
    private async Task<(RedisStreamSubjectWriter<ICacheEvent> Sut, SignalingFetchWaiter Bell, ObservedFetchWaiter Reader)> StartSpacedAsync()
    {
        var bell = new SignalingFetchWaiter(_context.PollInterval, FarPoll, _clock, minReadInterval: Spacing);
        bell.SetNotifyLive(true);
        var reader = new ObservedFetchWaiter(bell);
        _disposables.Add(reader);
        var sut = Create(reader);
        _disposables.Add(sut);
        await reader.ReadAsync();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        await reader.ReadAsync();
        await reader.ReadAsync();
        return (sut, bell, reader);
    }

    private Task<(RedisStreamSubjectWriter<ICacheEvent> Sut, SignalingFetchWaiter Bell, ObservedFetchWaiter Reader)> StartLiveAsync(string version) => StartLiveAsync(version, LiveIdle);

    /// <summary>A reader with a live doorbell on a stream whose entries it has read, waiting right after a check that took the group's position from the server.</summary>
    private async Task<(RedisStreamSubjectWriter<ICacheEvent> Sut, SignalingFetchWaiter Bell, ObservedFetchWaiter Reader)> StartLiveAsync(string version, TimeSpan? checkInterval)
    {
        _redis.Version.Returns(Version.Parse(version));
        _stream.HasCounts = version.StartsWith('7');
        var bell = new SignalingFetchWaiter(LivePoll, LiveWait, _clock, LiveIdle);
        bell.SetNotifyLive(true);
        var reader = new ObservedFetchWaiter(bell);
        _disposables.Add(reader);
        var sut = Create(reader, LivePoll, context: _context with { PositionCheckInterval = checkInterval });
        _disposables.Add(sut);
        await reader.ReadAsync();
        (await WaitUntil(() => _stream.HasGroup)).Should().BeTrue();
        Add("a");
        await reader.ReadAsync();
        await reader.ReadAsync();
        var asked = _stream.Calls(Op.Groups);
        _clock.Advance(LiveIdle);
        await reader.ReadAsync();
        _stream.Calls(Op.Groups).Should().Be(asked + 1);
        Interlocked.Exchange(ref _missedCount, 0);
        return (sut, bell, reader);
    }

    /// <summary>An entry of another node, and its doorbell's read, at each of the next <paramref name="seconds"/>.</summary>
    private async Task ReadEachSecondAsync(SignalingFetchWaiter bell, ObservedFetchWaiter reader, int seconds)
    {
        for (var second = 0; second < seconds; second++)
        {
            _clock.Advance(TimeSpan.FromSeconds(1));
            Add("busy");
            bell.Ring();
            await reader.ReadAsync();
        }
    }

    /// <summary>Ends once the reader waits out the last <paramref name="left"/> of the least time.</summary>
    private Task HeldForAsync(TimeSpan left) => _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(left));

    private RedisStreamSubjectWriter<ICacheEvent> Create(
        IFetchWaiter? waiter = null,
        TimeSpan? pollInterval = null,
        IEventFormatterProxy<ICacheEvent>? formatter = null,
        ICachingTelemetryProvider? telemetry = null,
        RedisStreamContext? context = null)
    {
        var connectionState = Substitute.For<IConnectionState>();
        connectionState.IsConnected.Returns(true);
        if (formatter is null)
        {
            formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
            formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>()).Returns(_ => new TestCacheEvent { Valid = true, Source = new Uri("urn:other") });
        }

        var poll = pollInterval ?? _context.PollInterval;
        var fetchWaiter = waiter ?? (_defaultWaiter = Track(new ObservedWaiter(new SignalingFetchWaiter(poll, timeProvider: _clock))));
        return new RedisStreamSubjectWriter<ICacheEvent>(
            (context ?? _context) with { PollInterval = poll },
            connectionState,
            _redis,
            _events.Writer,
            formatter,
            Substitute.For<ILogger>(),
            telemetry ?? Substitute.For<ICachingTelemetryProvider>(),
            Substitute.For<IRedisProfiler>(),
            fetchWaiter,
            () =>
            {
                Interlocked.Increment(ref _missedCount);
                _missed.TrySetResult();
            },
            _stop.Token,
            _stream,
            _clock);
    }

    /// <summary>Wraps a waiter to tell when a wait longer than the poll, a backoff, begins, and on which wait.</summary>
    private sealed class ObservedWaiter(SignalingFetchWaiter inner) : IFetchWaiter
    {
        private readonly SemaphoreSlim _longWait = new(0);
        private readonly List<int> _longWaits = [];
        private int _waits;

        public bool ObservesReads => inner.ObservesReads;

        public bool DoorbellLive => inner.DoorbellLive;

        public bool PollRanOut => inner.PollRanOut;

        /// <summary>Runs on the writer's thread at the start of each timed wait, with its number and timeout, before the inner waiter is called.</summary>
        public Action<int, TimeSpan>? BeforeWait { get; set; }

        /// <summary>The numbers of the timed waits longer than the poll, in the order they began.</summary>
        public IReadOnlyList<int> LongWaits
        {
            get
            {
                lock (_longWaits)
                {
                    return [.. _longWaits];
                }
            }
        }

        /// <summary>Completes when a wait longer than the poll has begun that was not yet awaited; fails if none begins in time.</summary>
        public Task LongWait() => _longWait.WaitAsync(TestContext.Current.CancellationToken);

        public void ReadStarting() => inner.ReadStarting();

        public Task WaitAsync(CancellationToken cancellationToken) => inner.WaitAsync(cancellationToken);

        public Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken)
        {
            var ordinal = Interlocked.Increment(ref _waits);
            BeforeWait?.Invoke(ordinal, timeout);
            if (timeout > TimeSpan.FromSeconds(6))
            {
                lock (_longWaits)
                {
                    _longWaits.Add(ordinal);
                }

                _longWait.Release();
            }

            return inner.WaitAsync(timeout, cancellationToken);
        }

        public void Signal() => inner.Signal();

        public DoorbellHealth ObserveRead(bool fromOthers) => inner.ObserveRead(fromOthers);

        public void Dispose()
        {
            _longWait.Dispose();
            inner.Dispose();
        }
    }
}
