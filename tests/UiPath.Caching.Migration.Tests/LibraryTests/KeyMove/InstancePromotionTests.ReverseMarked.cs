using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A no-origin write in the reverse two-copy states writes the source first with its marker, so a crash never leaves neither copy; its marker is cleaned by the promoter and the sweeper.
public sealed partial class InstancePromotionTests
{
    private const string CrashMessage = "The writer stopped here.";
    private const string OldValue = "old";
    private const string NewValue = "new";

    // The first call of a reverse no-origin write is the source write with its marker.
    private const int ReverseSourceWriteCall = 1;

    // Destination calls of a reverse no-origin write: 1 WIT of the source write, 2 SDEL of the destination copy, 3 CHK of it.
    private const int ReverseDestinationDeleteCall = 2;

    // Calls a reverse no-origin write sends in all: BUMP, WIT, CHK, SDEL, WIT, CHK, UNMK.
    private const int ReverseMarkedCalls = 7;

    // Source calls of a reverse promotion after its delete: 5 witness of the delete, 6 the read of the marker, 7 the cleanup's own first call.
    private const int MarkerReadCall = 6;
    private const int CleanupFirstCall = 7;

    // Source calls of a reverse cleanup: 1 snapshot, 2 witness of its delete of the destination copy, 3 the clearing of the marker.
    private const int ClearMarkerCall = 3;

    private const string MarkerCleanupFailuresCounter = KeyMoveTelemetry.MarkerCleanupFailuresInstrument;
    private const string RedisFailure = "redis";
    private const string TimeoutFailure = "timeout";
    private const string CancelledFailure = "cancelled";

    public static TheoryData<bool, string, int> FailingCleanups
    {
        get
        {
            var data = new TheoryData<bool, string, int>();
            foreach (var scripts in new[] { true, false })
            {
                data.Add(scripts, RedisFailure, MarkerReadCall);
                data.Add(scripts, TimeoutFailure, CleanupFirstCall);
                data.Add(scripts, CancelledFailure, MarkerReadCall);
                data.Add(scripts, CancelledFailure, CleanupFirstCall);
            }

            return data;
        }
    }

    public static TheoryData<bool, int> ReverseWriterCrashes
    {
        get
        {
            var data = new TheoryData<bool, int>();
            foreach (var scripts in new[] { true, false })
            {
                for (var call = 1; call <= ReverseMarkedCalls; call++)
                {
                    data.Add(scripts, call);
                }
            }

            return data;
        }
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copied)]
    public async Task A_reverse_no_origin_write_writes_the_source_with_its_marker_before_it_deletes_the_destination_copy(bool scripts, string stage)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "reverse-marked";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Fence, OldFence);
        RedisValue sourceAtDelete = default;
        RedisValue markerAtDelete = default;
        var dst = AtCall(kit.RawDst, ReverseDestinationDeleteCall, before: async () =>
        {
            sourceAtDelete = await kit.RawSrc.StringGetAsync(l.Effect.Data);
            markerAtDelete = await kit.RawSrc.StringGetAsync(l.Effect.Marker);
        });

        var result = await Writer(kit, dst: dst).WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        sourceAtDelete.Should().Be((RedisValue)NewValue);
        markerAtDelete.IsNull.Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(l.Effect.Fence)).Should().NotBe((RedisValue)OldFence).And.NotBe(RedisValue.Null);
        await ShouldWitnessEachOtherAsync(kit, l, n);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)NewValue);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_reverse_no_origin_write_marks_the_source_before_it_deletes_the_destination_copy_and_a_delete_deletes_it_first_with_no_marker(bool scripts, bool delete)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-write-or-delete";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        var destinationHeldAtSourceStep = !delete;
        var markedAfterSourceStep = !delete;
        var src = AtCall(kit.RawSrc, ReverseSourceWriteCall, before: async () => destinationHeldAtSourceStep = await kit.RawDst.KeyExistsAsync(n.Effect.Data), after: async () => markedAfterSourceStep = await kit.RawSrc.KeyExistsAsync(l.Effect.Marker));

        var result = await Writer(kit, src: src).WriteAsync(kit.Group, logical, NoOriginCache, state, delete ? RedisValue.Null : NewValue, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(InstanceWriteResult.Applied);
        destinationHeldAtSourceStep.Should().Be(!delete);
        markedAfterSourceStep.Should().Be(!delete);
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be(delete ? RedisValue.Null : (RedisValue)NewValue);
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(delete ? RedisValue.Null : (RedisValue)NewValue);
    }

    [Theory]
    [MemberData(nameof(ReverseWriterCrashes))]
    public async Task A_reverse_no_origin_write_that_stops_at_any_step_leaves_a_copy(bool scripts, int crash)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-crashed";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        var sent = new int[1];
        var writer = Writer(kit, src: Crashing(kit.RawSrc, crash, sent), dst: Crashing(kit.RawDst, crash, sent));

        await FluentActions.Awaiting(() => writer.WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct))
            .Should().ThrowAsync<InvalidOperationException>().WithMessage(CrashMessage);

        // Whichever step the writer stopped before, the old value or the new one is still stored: a no-origin cache cannot load either again.
        var source = await kit.RawSrc.StringGetAsync(l.Effect.Data);
        var destination = await kit.RawDst.StringGetAsync(n.Effect.Data);
        using var scope = new AssertionScope();
        (source.HasValue || destination.HasValue).Should().BeTrue();
        if (crash > ReverseSourceWriteCall)
        {
            source.Should().Be((RedisValue)NewValue);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_no_origin_write_that_stops_before_the_destination_delete_keeps_both_values(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-stopped";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        var dst = AtCall(kit.RawDst, ReverseDestinationDeleteCall, before: () => Task.FromException(new InvalidOperationException(CrashMessage)));

        await FluentActions.Awaiting(() => Writer(kit, dst: dst).WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct))
            .Should().ThrowAsync<InvalidOperationException>();

        using var scope = new AssertionScope();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be((RedisValue)OldValue);
        (await kit.RawSrc.StringGetAsync(l.Effect.Marker)).IsNull.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marker_on_the_source_runs_the_cleanup_and_publishes_nothing_over_the_new_value(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-marker-capture";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);

        // The writer has written the source with its marker and waits before it deletes the destination copy.
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dst = AtCall(kit.RawDst, ReverseDestinationDeleteCall, before: () =>
        {
            reached.SetResult();
            return release.Task;
        });
        var write = Writer(kit, dst: dst).WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct);
        await Task.WhenAny(reached.Task, write);
        reached.Task.IsCompleted.Should().BeTrue();

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.MarkerCleaned);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();

        // The writer then finds its destination delete done and its marker gone, and still ends applied on the new value.
        release.SetResult();
        (await write).Should().Be(InstanceWriteResult.Applied);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)NewValue);
    }

    [Fact]
    public async Task A_reverse_delete_of_the_destination_copy_that_the_source_marker_waited_for_cleans_the_marker()
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-marker-after-delete";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, "v1");

        // A writer sets its marker on the source after the capture, and the promotion's delete of the destination copy lands before the writer's own.
        var dst = At(kit.RawDst, EffectStep, after: () => kit.RawSrc.StringSetAsync(l.Effect.Marker, "m1"));

        (await Witness(kit, dst: dst).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        using var scope = new AssertionScope();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();
    }

    [Fact]
    public async Task A_refused_reverse_delete_of_the_destination_copy_ends_the_unit_with_no_cleanup()
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-refused-delete";
        var n = Records(kit, RecordSide.Dst, logical);
        await kit.RawDst.StringSetAsync(n.Effect.Data, "v1");

        // The destination copy changes right before the delete, which compares the snapshot and refuses.
        var refused = false;
        var sent = new List<string>();
        var src = Recording(kit.RawSrc, RecordSide.Src, () => refused, sent);
        var cut = At(kit.RawDst, EffectStep, before: () => kit.RawDst.StringSetAsync(n.Effect.Data, "v2"), after: () =>
        {
            refused = true;
            return Task.CompletedTask;
        });
        var dst = Recording(cut, RecordSide.Dst, () => refused, sent);

        (await Witness(kit, src: src, dst: dst).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceChanged);

        using var scope = new AssertionScope();
        refused.Should().BeTrue();
        sent.Should().BeEmpty();
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_marked_write_to_the_source_between_the_capture_and_the_publish_makes_the_fence_refuse_the_publish(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-fence";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);

        // The writer's marked write to the source lands right before the publish is sent, and it stops before the delete of the destination copy.
        var stopped = Writer(kit, dst: AtCall(kit.RawDst, ReverseDestinationDeleteCall, before: () => Task.FromException(new InvalidOperationException(CrashMessage))));
        var cut = AtCall(kit.RawSrc, PublishCall, before: async () =>
            await FluentActions.Awaiting(() => stopped.WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct)).Should().ThrowAsync<InvalidOperationException>());

        var outcome = await Witness(kit, src: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.FenceMoved);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeTrue();
        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be((RedisValue)OldValue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_cleanup_that_stops_between_its_two_deletes_keeps_the_source_value_and_a_later_sweeper_finishes_it(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-cleanup-stopped";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Data, NewValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Marker, "m1");

        // Source calls of the cleanup: 1 snapshot, 2 witness of the destination delete, 3 the clearing of the marker.
        var stopping = AtCall(kit.RawSrc, ClearMarkerCall, before: () => Task.FromException(new InvalidOperationException(CrashMessage)));
        await FluentActions.Awaiting(() => Witness(kit, src: stopping).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().ThrowAsync<InvalidOperationException>();

        using (new AssertionScope())
        {
            (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
            (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
            (await kit.RawSrc.StringGetAsync(l.Effect.Marker)).Should().Be((RedisValue)"m1");
        }

        (await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().Be(InstancePromotionOutcome.MarkerCleaned);

        using var finished = new AssertionScope();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)NewValue);
    }

    [Theory]
    [MemberData(nameof(FailingCleanups))]
    public async Task A_cleanup_that_fails_after_a_landed_reverse_delete_leaves_the_move_done_and_the_marker_to_the_sweeper(bool scripts, string failure, int call)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-cleanup-failed";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, "v1");
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var warnings = new WarningLogger();
        var counted = new List<long>();
        using var listener = CountMarkerCleanupFailures(kit.Group, counted);

        // A writer sets its marker on the source once the promotion's delete of the destination copy landed; the cleanup then fails.
        var dst = AtCall(kit.RawDst, DeleteCall, after: () => kit.RawSrc.StringSetAsync(l.Effect.Marker, "m1"));
        var src = AtCall(kit.RawSrc, call, before: () => FailAsync(failure, caller));

        var outcome = await Witness(kit, src: src, dst: dst, logger: warnings).PromoteAsync(kit.Group, logical, state, Options(kit), caller.Token);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.Moved);
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(l.Effect.Marker)).Should().Be((RedisValue)"m1");
        warnings.Warnings.Should().ContainSingle().Which.Should().Contain(kit.Group);
        counted.Should().Equal(1);
        (await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().Be(InstancePromotionOutcome.MarkerCleaned);
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copied)]
    public async Task The_sweeper_cleans_a_marker_on_the_source_of_a_reverse_group_in_both_two_copy_states(bool scripts, string stage)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())! with { State = stage };
        var logical = kit.LibraryPrefix + "reverse-swept";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Data, NewValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Marker, "m1");

        (await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().Be(InstancePromotionOutcome.MarkerCleaned);

        using var scope = new AssertionScope();
        (await kit.RawDst.KeyExistsAsync(n.Effect.Data)).Should().BeFalse();
        (await kit.RawSrc.KeyExistsAsync(l.Effect.Marker)).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(l.Effect.Data)).Should().Be((RedisValue)NewValue);
        var cleanup = (await kit.RawDst.SetMembersAsync(n.Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawSrc.SetContainsAsync(l.PeerWitnesses, cleanup)).Should().BeTrue();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)NewValue);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_marker_whose_write_has_not_landed_on_the_source_is_kept_with_the_destination_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-marker-kept";
        var (l, n) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        await kit.RawDst.StringSetAsync(n.Effect.Data, OldValue);
        await kit.RawSrc.StringSetAsync(l.Effect.Marker, "m1");

        (await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)).Should().Be(InstancePromotionOutcome.MarkerKept);

        (await kit.RawDst.StringGetAsync(n.Effect.Data)).Should().Be((RedisValue)OldValue);
        (await kit.RawSrc.StringGetAsync(l.Effect.Marker)).Should().Be((RedisValue)"m1");
    }

    // Throws, as a writer that stopped, before the call that is the n-th of both instances together; the room read before a write's first step is not counted.
    private static IDatabase Crashing(IDatabase database, int crash, int[] calls) => InterceptingProxy.Wrap(database, (method, args) =>
        {
            var script = method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string text, RedisKey[], RedisValue[], CommandFlags] && !text.Contains(RoomStep, StringComparison.Ordinal);
            if ((script || method.Name == nameof(IDatabase.CreateTransaction)) && Interlocked.Increment(ref calls[0]) == crash)
            {
                throw new InvalidOperationException(CrashMessage);
            }

            return InterceptingProxy.Proceed;
        });

    private static Task FailAsync(string failure, CancellationTokenSource caller)
    {
        switch (failure)
        {
            case TimeoutFailure:
                return Task.FromException(new TimeoutException(CrashMessage));
            case CancelledFailure:
                caller.Cancel();
                return Task.CompletedTask;
            default:
                return Task.FromException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, CrashMessage));
        }
    }

    private static System.Diagnostics.Metrics.MeterListener CountMarkerCleanupFailures(string group, List<long> counted)
    {
        var listener = new System.Diagnostics.Metrics.MeterListener
        {
            InstrumentPublished = (instrument, subscriber) =>
            {
                if (instrument.Meter.Name == KeyMoveTelemetry.MeterName && instrument.Name == MarkerCleanupFailuresCounter)
                {
                    subscriber.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            if (tags.ToArray().Any(tag => tag.Key == "group" && Equals(tag.Value, group)))
            {
                lock (counted)
                {
                    counted.Add(value);
                }
            }
        });
        listener.Start();
        return listener;
    }

    // Records every command the side is sent once the recording flag is up.
    private static IDatabase Recording(IDatabase database, RecordSide side, Func<bool> recording, List<string> sent) => InterceptingProxy.Wrap(database, (method, _) =>
    {
        if (recording() && (method.Name.EndsWith("Async", StringComparison.Ordinal) || method.Name == nameof(IDatabase.CreateTransaction)))
        {
            sent.Add($"{side}:{method.Name}");
        }

        return InterceptingProxy.Proceed;
    });
}
