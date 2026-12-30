using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The batch read of the client where one server answers alone, against two servers in memory.
public sealed class InstanceMoveClientBatchReadTests
{
    private const string Fwd = MoverPasses.Forward;
    private const string Rev = MoverPasses.Reverse;

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    public static TheoryData<string, string> TwoCopyStates => new()
    {
        { KeyMoveStates.Copying, Fwd },
        { KeyMoveStates.Copied, Fwd },
        { KeyMoveStates.Preparing, Rev },
        { KeyMoveStates.Switching, Rev },
        { KeyMoveStates.Copying, Rev },
        { KeyMoveStates.Copied, Rev },
        { KeyMoveStates.Done, Rev },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static PathRead<Item> Absent => PathRead<Item>.Of(ReadOutcome.Absent);

    private static PathRead<Item> Unavailable => PathRead<Item>.Of(ReadOutcome.Unavailable);

    [Theory]
    [InlineData(KeyMoveStates.Off, true)]
    [InlineData(KeyMoveStates.Done, false)]
    public async Task Where_one_server_answers_alone_a_batch_is_one_command_on_it(string stage, bool onSource)
    {
        var rig = Rig().At(stage);
        var (asked, other) = onSource ? (rig.Src, rig.Dst) : (rig.Dst, rig.Src);
        asked["lib:a"] = "1";
        asked["lib:b"] = "2";
        other["lib:a"] = "of the other server";

        var reads = await rig.Path.TryReadManyAsync(["a", "b"], Ct);

        reads.Should().Equal(Found("1"), Found("2"));
        asked.Commands.Should().Equal("MGET lib:a lib:b");
        other.Commands.Should().BeEmpty();
        rig.Path.ReadsMany.Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(TwoCopyStates))]
    public async Task Where_two_copies_answer_a_batch_is_one_script_on_each_server(string stage, string direction)
    {
        var rig = Rig().At(stage, direction);
        rig.Src.Sampling = keys => Samples(keys, "1");
        rig.Dst.Sampling = keys => Samples(keys, "1");

        rig.Path.ReadsMany.Should().BeTrue();
        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().Equal(Found("1"), Found("1"));

        rig.Src.Commands.Should().ContainSingle().Which.Should().StartWith("SAMPLE ");
        rig.Dst.Commands.Should().ContainSingle().Which.Should().StartWith("SAMPLE ");
    }

    [Fact]
    public async Task A_batch_of_two_copies_is_one_call_per_checkpoint_pair_of_a_destination_slot()
    {
        var rig = Rig(new(DestinationCluster: true)).At(KeyMoveStates.Copied);
        var (sources, destinations) = (new ConcurrentQueue<RedisKey[]>(), new ConcurrentQueue<RedisKey[]>());
        rig.Src.Sampling = keys => Samples(keys, "1", sources);
        rig.Dst.Sampling = keys => Samples(keys, "1", destinations);

        (await rig.Path.TryReadManyAsync(["{a}1", "{b}1", "{a}2"], Ct)).Should().Equal(Found("1"), Found("1"), Found("1"));

        foreach (var calls in new[] { sources, destinations })
        {
            calls.Select(keys => string.Join(' ', keys.Skip(3).Where((_, i) => i % 5 == 0))).Should().BeEquivalentTo("lib:{a}1 lib:{a}2", "lib:{b}1");
        }

        sources.Select(keys => keys[0]).Distinct().Should().ContainSingle("a source without slots has one control record");
        sources.Select(keys => keys[2]).Distinct().Should().HaveCount(2, "it holds the witnesses of each destination slot apart");
    }

    [Theory]
    [InlineData(100, 1)]
    [InlineData(101, 2)]
    public async Task A_call_samples_a_limited_number_of_keys(int count, int calls)
    {
        var rig = Rig().At(KeyMoveStates.Copied);
        rig.Src.Sampling = keys => Samples(keys, "1");
        rig.Dst.Sampling = keys => Samples(keys, "1");

        (await rig.Path.TryReadManyAsync([.. Enumerable.Range(0, count).Select(i => $"k{i}")], Ct)).Should().HaveCount(count).And.OnlyContain(read => read == Found("1"));

        rig.Src.Commands.Should().HaveCount(calls);
        rig.Dst.Commands.Should().HaveCount(calls);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task A_side_that_does_not_answer_the_batch_gets_no_further_command_and_answers_as_a_single_read(bool source, bool timeout)
    {
        Exception failure = timeout ? new RedisTimeoutException(CommandFlags.DemandMaster, "no reply", CommandStatus.Sent) : DatabaseHooks.Down();
        var single = Silent();
        var expected = await single.Path.ReadAsync("a", Ct);
        var rig = Silent();

        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().Equal(expected, expected);

        expected.Should().Be(Unavailable);
        rig.Src.Commands.Should().ContainSingle().Which.Should().StartWith("SAMPLE ");
        rig.Dst.Commands.Should().ContainSingle().Which.Should().StartWith("SAMPLE ");
        rig.Breaker.State.Should().Be(SourceBreakerState.Closed, "one batch counts once");

        MemoryMoveRig Silent()
        {
            var made = Rig().At(KeyMoveStates.Copied);
            var (failing, other) = source ? (made.Src, made.Dst) : (made.Dst, made.Src);
            failing.Sampling = _ => throw failure;
            other.Sampling = keys => Samples(keys, "1");
            made.Src.SampleFails = made.Dst.SampleFails = failure;
            return made;
        }
    }

    [Fact]
    public async Task Only_the_keys_of_the_call_that_got_no_answer_have_none()
    {
        var rig = Rig(new(DestinationCluster: true)).At(KeyMoveStates.Copied);
        rig.Src.Sampling = keys => Samples(keys, "1");
        rig.Dst.Sampling = keys => keys[3] == "lib:{b}1" ? throw DatabaseHooks.Down() : Samples(keys, "1");

        (await rig.Path.TryReadManyAsync(["{a}1", "{b}1", "{a}2"], Ct)).Should().Equal(Found("1"), Unavailable, Found("1"));

        rig.Src.Count("SINGLE").Should().Be(0);
        rig.Dst.Count("SINGLE").Should().Be(0);
    }

    [Fact]
    public async Task A_refused_script_leaves_its_keys_to_the_single_read()
    {
        var rig = Rig().At(KeyMoveStates.Copied);
        rig.Src.Sampling = keys => Samples(keys, "1");
        rig.Dst.Sampling = _ => throw new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.DemandMaster, "ERR refused");
        rig.Src.SampleFails = rig.Dst.SampleFails = DatabaseHooks.Down();

        await rig.Path.TryReadManyAsync(["a", "b"], Ct);

        rig.Dst.Count("SINGLE").Should().BePositive();
    }

    [Fact]
    public async Task An_open_breaker_stops_a_batch_of_two_copies()
    {
        var rig = Rig().At(KeyMoveStates.Copied);
        rig.Breaker.Failed();
        rig.Breaker.Failed();

        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().BeNull();

        AssertSilent(rig);
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task Before_the_copies_a_batch_reads_nothing(string stage)
    {
        var rig = Rig().At(stage, Fwd);

        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().BeNull();

        rig.Path.ReadsMany.Should().BeFalse();
        AssertSilent(rig);
    }

    [Fact]
    public async Task A_node_with_no_state_or_with_a_gate_that_lags_its_state_reads_no_batch()
    {
        var rig = Rig();
        (await rig.Path.TryReadManyAsync(["a"], Ct)).Should().BeNull("no state is known");
        rig.Path.ReadsMany.Should().BeFalse();

        rig.At(KeyMoveStates.Done).Runtime.SwitchesGate = false;
        rig.Runtime.Gate.Switch(MemoryMoveRig.Group, 4, "id4");
        (await rig.Path.TryReadManyAsync(["a"], Ct)).Should().BeNull("the gate does not show the adopted state yet");

        rig.Runtime.CatchUps.Should().Be(0, "the single reads catch up");
        AssertSilent(rig);
    }

    [Fact]
    public async Task A_node_on_a_pending_done_reads_a_batch_only_once_the_destination_control_holds_it()
    {
        var rig = Rig();
        rig.Dst["lib:a"] = "1";
        var pending = MemoryMoveRig.Pending(KeyMoveStates.Done, MemoryMoveRig.State(KeyMoveStates.Copied));
        rig.Runtime.Current = pending;
        rig.Src.Sampling = keys => Samples(keys, "of both");
        rig.Dst.Sampling = keys => Samples(keys, "of both");

        (await rig.Path.TryReadManyAsync(["a"], Ct)).Should().Equal([Found("of both")], "the pending state's data still belongs to the state it leaves");
        rig.Dst.Count("MGET").Should().Be(0);

        rig.Dst.ControlId = pending.Id;
        (await rig.Runtime.CommitCheck(MemoryMoveRig.Group).SeenAsync(rig.Runtime, MemoryMoveRig.Group, "lib:a")).Should().BeTrue();
        (await rig.Path.TryReadManyAsync(["a"], Ct)).Should().Equal(Found("1"));
    }

    [Fact]
    public async Task A_node_on_a_pending_start_still_reads_a_batch_of_the_source()
    {
        var rig = Rig();
        rig.Src["lib:a"] = "1";
        rig.Runtime.Current = MemoryMoveRig.Pending(KeyMoveStates.Preparing, MemoryMoveRig.State(KeyMoveStates.Off, "none"));

        rig.Path.ReadsMany.Should().BeTrue();
        (await rig.Path.TryReadManyAsync(["a"], Ct)).Should().Equal(Found("1"));
    }

    [Fact]
    public async Task An_open_breaker_stops_a_batch_of_the_source_and_none_of_the_destination()
    {
        var rig = Rig().At(KeyMoveStates.Off);
        rig.Breaker.Failed();
        rig.Breaker.Failed();
        rig.Breaker.State.Should().Be(SourceBreakerState.Open);

        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().BeNull();
        AssertSilent(rig);

        rig.At(KeyMoveStates.Done);
        (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().Equal(Absent, Absent);
    }

    [Theory]
    [InlineData("connection", true)]
    [InlineData("timeout", true)]
    [InlineData("reply", false)]
    public async Task A_batch_the_source_does_not_answer_is_unavailable_and_counts_once_for_the_breaker(string failure, bool counts)
    {
        var rig = Rig().At(KeyMoveStates.Off);
        rig.Src.Answering = _ => throw Failure(failure);

        (await rig.Path.TryReadManyAsync(["a", "b", "c"], Ct)).Should().Equal(Unavailable, Unavailable, Unavailable);

        rig.Src.Commands.Should().Equal("MGET lib:a lib:b lib:c");
        rig.Breaker.State.Should().Be(SourceBreakerState.Closed, "the breaker opens at the second failure");
        await rig.Path.TryReadManyAsync(["a", "b", "c"], Ct);
        rig.Breaker.State.Should().Be(counts ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "NOPERM User app has no permissions to run the 'mget' command")]
    [InlineData(KeyMoveStates.Done, "NOPERM User app has no permissions to run the 'mget' command")]
    [InlineData(KeyMoveStates.Off, "NOPERM No permissions to access a key")]
    [InlineData(KeyMoveStates.Off, "ERR unknown command 'MGET', with args beginning with: 'lib:a' 'lib:b'")]
    public async Task A_batch_the_server_refuses_reads_nothing_and_does_not_count_for_the_breaker(string stage, string reply)
    {
        var rig = Rig().At(stage);
        rig.Src.Answering = rig.Dst.Answering = _ => throw Refused(reply);

        for (var i = 0; i < 2; i++)
        {
            (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().BeNull("each key can still be read by itself");
        }

        rig.Breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_batch_refused_for_one_slot_reads_nothing_and_holds_its_admission_until_every_slot_replied()
    {
        var rig = Rig(new(SourceCluster: true)).At(KeyMoveStates.Off);
        var late = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Src.Answering = keys => keys[0] == "lib:{b}" ? throw Refused("NOPERM No permissions to access a key") : late.Task;

        var batch = rig.Path.TryReadManyAsync(["{a}", "{b}"], Ct).AsTask();
        batch.IsCompleted.Should().BeFalse("the other slot has not replied");
        late.SetResult();

        (await batch).Should().BeNull();
    }

    [Fact]
    public async Task A_slot_with_no_reply_counts_for_the_breaker_when_another_slot_is_refused()
    {
        var rig = Rig(new(SourceCluster: true)).At(KeyMoveStates.Off);
        rig.Src.Answering = keys => throw (keys[0] == "lib:{a}" ? Refused("NOPERM No permissions to access a key") : Failure("timeout"));

        (await rig.Path.TryReadManyAsync(["{a}", "{b}"], Ct)).Should().BeNull();
        rig.Breaker.State.Should().Be(SourceBreakerState.Closed, "the breaker opens at the second failure");
        (await rig.Path.TryReadManyAsync(["{a}", "{b}"], Ct)).Should().BeNull();

        rig.Breaker.State.Should().Be(SourceBreakerState.Open);
    }

    [Fact]
    public async Task A_batch_the_destination_does_not_answer_is_unavailable_and_does_not_count_for_the_breaker()
    {
        var rig = Rig().At(KeyMoveStates.Done);
        rig.Dst.Answering = _ => throw DatabaseHooks.Down();

        for (var i = 0; i < 2; i++)
        {
            (await rig.Path.TryReadManyAsync(["a", "b"], Ct)).Should().Equal(Unavailable, Unavailable);
        }

        rig.Breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, 5)]
    [InlineData(KeyMoveStates.Done, 6)]
    public async Task A_transition_that_starts_during_a_batch_waits_for_its_last_reply(string stage, long next)
    {
        var rig = Rig(new(SourceCluster: true, DestinationCluster: true)).At(stage);
        var server = stage == KeyMoveStates.Off ? rig.Src : rig.Dst;
        var replies = new Dictionary<RedisKey, TaskCompletionSource>
        {
            ["lib:{a}"] = new(TaskCreationOptions.RunContinuationsAsynchronously),
            ["lib:{b}"] = new(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        server.Answering = keys => replies[keys[0]].Task;
        var gate = rig.Runtime.Gate;

        var batch = rig.Path.TryReadManyAsync(["{a}", "{b}"], Ct).AsTask();
        gate.Switch(MemoryMoveRig.Group, next, "next");

        server.Count("MGET").Should().Be(2);
        gate.OlderUnits(MemoryMoveRig.Group).Should().Be(1, "the batch holds one unit");
        replies["lib:{a}"].SetResult();
        batch.IsCompleted.Should().BeFalse();
        gate.OlderUnits(MemoryMoveRig.Group).Should().Be(1, "one reply is still out");
        replies["lib:{b}"].SetResult();
        await batch;
        gate.OlderUnits(MemoryMoveRig.Group).Should().Be(0);
    }

    [Fact]
    public async Task Each_value_is_judged_by_itself_and_the_answers_keep_the_order_of_the_keys()
    {
        var rig = Rig().At(KeyMoveStates.Off);
        rig.Src["lib:a"] = "1";
        rig.Src["lib:bad"] = "junk:";
        rig.Src["lib:null"] = "null:";
        rig.Src["lib:old"] = "exp:";
        rig.Src["lib:b"] = "2";

        var reads = await rig.Path.TryReadManyAsync(["b", "missing", "bad", "a", "null", "b", "old"], Ct);

        reads.Should().Equal(Found("2"), Absent, PathRead<Item>.Of(ReadOutcome.Unreadable), Found("1"), Absent, Found("2"), Absent);
        rig.Src.Commands.Should().Equal("MGET lib:b lib:missing lib:bad lib:a lib:null lib:b lib:old");
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, false)]
    [InlineData(KeyMoveStates.Off, true)]
    [InlineData(KeyMoveStates.Done, false)]
    public async Task A_server_that_keeps_slots_apart_takes_one_command_per_slot_and_a_failed_one_leaves_the_others_answered(string stage, bool enforcedOnly)
    {
        var rig = Rig(new(SourceCluster: !enforcedOnly, SourceEnforcesSlots: enforcedOnly, DestinationCluster: true)).At(stage);
        var server = stage == KeyMoveStates.Off ? rig.Src : rig.Dst;
        server["lib:{a}1"] = "a1";
        server["lib:{a}2"] = "a2";
        server["lib:{b}1"] = "b1";
        server["lib:{c}1"] = "c1";
        string[] keys = ["{a}1", "{b}1", "{a}2", "{c}1", "{a}1"];

        (await rig.Path.TryReadManyAsync(keys, Ct)).Should().Equal(Found("a1"), Found("b1"), Found("a2"), Found("c1"), Found("a1"));
        server.Commands.Should().BeEquivalentTo("MGET lib:{a}1 lib:{a}2 lib:{a}1", "MGET lib:{b}1", "MGET lib:{c}1");

        server.Answering = sent => sent[0] == "lib:{c}1" ? Task.CompletedTask : throw DatabaseHooks.Down();
        (await rig.Path.TryReadManyAsync(keys, Ct)).Should().Equal(Unavailable, Unavailable, Unavailable, Found("c1"), Unavailable);
        rig.Breaker.State.Should().Be(SourceBreakerState.Closed, "two failed commands of one batch count once");
    }

    [Fact]
    public async Task Keys_that_share_a_slot_on_a_cluster_are_one_command()
    {
        var sameTag = Rig(new(SourceCluster: true)).At(KeyMoveStates.Off);
        await sameTag.Path.TryReadManyAsync(["{a}1", "{a}2"], Ct);
        sameTag.Src.Commands.Should().Equal("MGET lib:{a}1 lib:{a}2");

        var taggedPrefix = Rig(new(SourceCluster: true, SourcePrefix: "{app}:")).At(KeyMoveStates.Off);
        await taggedPrefix.Path.TryReadManyAsync(["a", "b"], Ct);
        taggedPrefix.Src.Commands.Should().Equal(["MGET lib:a lib:b"], "the prefix of the connection puts every key in one slot");
    }

    // The answer of a server that holds the value for every key and no evidence.
    private static RedisResult Samples(RedisKey[] keys, string value, ConcurrentQueue<RedisKey[]>? calls = null)
    {
        calls?.Enqueue(keys);
        return WitnessBatchReplyTests.Answer(MemoryMoveRig.State(KeyMoveStates.Copied).Id, [.. Enumerable.Repeat(value, (keys.Length - 3) / 5)]);
    }

    private static PathRead<Item> Found(string value) => new(ReadOutcome.Found, new Item(value), null);

    private static Exception Failure(string kind) => kind switch
    {
        "connection" => DatabaseHooks.Down(),
        "timeout" => new RedisTimeoutException(CommandFlags.DemandMaster, "no reply", CommandStatus.Sent),
        _ => new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.DemandMaster, "ERR the server refused the command"),
    };

    private static RedisServerException Refused(string reply) => new(RedisErrorKind.UnknownError, CommandFlags.DemandMaster, reply);

    private static void AssertSilent(MemoryMoveRig rig)
    {
        rig.Src.Commands.Should().BeEmpty();
        rig.Dst.Commands.Should().BeEmpty();
    }

    private MemoryMoveRig Rig(MemoryMoveRig.Layout? layout = null) => new(_clock, layout);
}
