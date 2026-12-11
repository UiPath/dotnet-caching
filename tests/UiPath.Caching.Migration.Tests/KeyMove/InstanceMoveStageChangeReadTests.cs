using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Reads of a node that is behind a stage change: it has not read the state the move wrote, or only its pending form.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveStageChangeReadTests(TwoServerFixture fixture)
{
    private const string Key = "k";
    private const string None = "none";
    private const string Fwd = MoverPasses.Forward;
    private const string Rev = MoverPasses.Reverse;
    private const string Pending = "pending";
    private const string Unavailable = "unavailable";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);

    private static readonly (string From, string FromDirection, string To, string ToDirection)[] AllEdges =
    [
        (KeyMoveStates.Off, None, KeyMoveStates.Preparing, Fwd),
        (KeyMoveStates.Preparing, Fwd, KeyMoveStates.Off, None),
        (KeyMoveStates.Preparing, Fwd, KeyMoveStates.Switching, Fwd),
        (KeyMoveStates.Preparing, Fwd, KeyMoveStates.Copying, Fwd),
        (KeyMoveStates.Switching, Fwd, KeyMoveStates.Off, None),
        (KeyMoveStates.Switching, Fwd, KeyMoveStates.Copying, Fwd),
        (KeyMoveStates.Copying, Fwd, KeyMoveStates.Copied, Fwd),
        (KeyMoveStates.Copying, Fwd, KeyMoveStates.Preparing, Rev),
        (KeyMoveStates.Copied, Fwd, KeyMoveStates.Copying, Fwd),
        (KeyMoveStates.Copied, Fwd, KeyMoveStates.Done, Fwd),
        (KeyMoveStates.Copied, Fwd, KeyMoveStates.Preparing, Rev),
        (KeyMoveStates.Preparing, Rev, KeyMoveStates.Copying, Rev),
        (KeyMoveStates.Switching, Rev, KeyMoveStates.Copying, Rev),
        (KeyMoveStates.Copying, Rev, KeyMoveStates.Copied, Rev),
        (KeyMoveStates.Copied, Rev, KeyMoveStates.Off, None),
        (KeyMoveStates.Done, Fwd, KeyMoveStates.Off, None),
    ];

    public static TheoryData<string, string, string, string, bool, bool> Edges => EdgeData(to => to != KeyMoveStates.Off);

    public static TheoryData<string, string, string, string, bool, bool> EdgesToOff => EdgeData(to => to == KeyMoveStates.Off);

    public static TheoryData<string, bool, bool> BehindCopying => new()
    {
        { KeyMoveStates.Preparing, false, false },
        { KeyMoveStates.Preparing, false, true },
        { KeyMoveStates.Preparing, true, false },
        { KeyMoveStates.Preparing, true, true },
        { KeyMoveStates.Switching, false, false },
        { KeyMoveStates.Switching, false, true },
        { KeyMoveStates.Switching, true, false },
        { KeyMoveStates.Switching, true, true },
    };

    public static TheoryData<string, string, string, bool> CommittedEdges => new()
    {
        { KeyMoveStates.Copying, Fwd, KeyMoveStates.Copied, false },
        { KeyMoveStates.Copying, Fwd, KeyMoveStates.Copied, true },
        { KeyMoveStates.Copying, Fwd, KeyMoveStates.Preparing, false },
        { KeyMoveStates.Copying, Fwd, KeyMoveStates.Preparing, true },
        { KeyMoveStates.Copying, Rev, KeyMoveStates.Copied, false },
        { KeyMoveStates.Copying, Rev, KeyMoveStates.Copied, true },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Edges))]
    public async Task A_node_that_read_only_the_pending_state_reads_under_the_state_it_leaves_and_sees_every_write_before_the_commit(
        string from, string fromDirection, string to, string toDirection, bool hash, bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, fromDirection == Rev, new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin });
        var (durable, pending) = await PendingAsync(rig, from, fromDirection, to, toDirection);
        var runtime = rig.Runtime;
        var latest = new Latest();
        latest.Took(await SetAsync(rig, hash, "v1"), "v1");

        // A node that has not read the pending state writes before the control records commit; a node that read it reads.
        latest.Took(await SetAsync(rig, hash, "v2"), "v2");
        latest.Value.Should().Be(ClosesWrites(from, fromDirection, noOrigin) ? null : "v2");
        runtime.Current = pending;
        (await ReadAsync(rig, hash)).Should().Be(latest.Value, "the pending state's data still belongs to the state it leaves");

        runtime.Current = durable;
        latest.Took(await RemoveAsync(rig, hash), null);
        runtime.Current = pending;
        (await ReadAsync(rig, hash)).Should().Be(latest.Value);
        runtime.CatchUps.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(EdgesToOff))]
    public async Task A_node_that_read_a_pending_off_reads_where_its_writes_go(string from, string fromDirection, string to, string toDirection, bool hash, bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, fromDirection == Rev, new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin });
        var (_, pending) = await PendingAsync(rig, from, fromDirection, to, toDirection);
        var runtime = rig.Runtime;
        runtime.Current = pending;

        (await SetAsync(rig, hash, "v2")).Should().Be(WriteOutcome.Committed);
        (await ReadAsync(rig, hash)).Should().Be("v2");
        (await RemoveAsync(rig, hash)).Should().Be(WriteOutcome.Committed);
        (await ReadAsync(rig, hash)).Should().BeNull();
        runtime.CatchUps.Should().Be(0);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_read_before_the_node_has_any_answer_reads_the_state_once_and_one_after_an_answer_with_no_state_reads_none(bool hash, bool answered)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, false);
        var off = (await rig.UseAsync(KeyMoveStates.Off)) with { Direction = None };
        var runtime = rig.Runtime;
        runtime.Current = off;
        (await SetAsync(rig, hash, "v1")).Should().Be(WriteOutcome.Committed);
        runtime.Current = null;
        runtime.NoAnswer = !answered;
        var bound = new CatchUpBound(runtime, () =>
        {
            runtime.Current = off;
            runtime.NoAnswer = false;
            return Task.CompletedTask;
        });

        (await bound.ReadOnceAsync(rig, hash)).Should().Be(answered ? Unavailable : "v1");

        runtime.CatchUps.Should().Be(answered ? 0 : 1);
    }

    [Theory]
    [MemberData(nameof(CommittedEdges))]
    public async Task A_read_of_a_node_that_has_not_read_the_committed_state_catches_up_once_and_answers(string from, string fromDirection, string to, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, fromDirection == Rev);
        var durable = await rig.UseAsync(from, fromDirection == Rev);
        var runtime = rig.Runtime;
        (await SetAsync(rig, hash, "v1")).Should().Be(WriteOutcome.Committed);
        var toDirection = to == KeyMoveStates.Preparing ? Rev : fromDirection;
        (await rig.Kit.RunAsync(durable, TwoServerKit.Target(durable, to, toDirection) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var bound = new CatchUpBound(runtime, async () => runtime.Current = await rig.Kit.ReadStateAsync());

        (await bound.ReadOnceAsync(rig, hash)).Should().Be("v1");

        runtime.CatchUps.Should().Be(1);
        runtime.Current!.State.Should().Be(to);
    }

    // A node that adopted the durable Copying state writes a cache with no origin, which takes the key off the source; a node behind it reads.
    [Theory]
    [MemberData(nameof(BehindCopying))]
    public async Task A_no_origin_miss_of_a_node_behind_the_copying_state_catches_up_and_reads_the_moved_key(string from, bool hash, bool staleDurableView)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, false, new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        var copying = await rig.UseAsync(KeyMoveStates.Copying);
        var runtime = rig.Runtime;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, copying.Ep, copying.Id);
        runtime.Current = copying with { State = KeyMoveStates.Off, Direction = None };
        (await SetAsync(rig, hash, "v1")).Should().Be(WriteOutcome.Committed);
        runtime.Current = copying;
        (await SetAsync(rig, hash, "v2")).Should().Be(WriteOutcome.Committed);
        var lagging = Lagging(rig, Behind(copying, from, staleDurableView));
        var bound = new CatchUpBound(lagging, () =>
        {
            lagging.Current = copying;
            return Task.CompletedTask;
        });

        (await bound.ReadOnceAsync(rig, hash, lagging)).Should().Be("v2");

        lagging.CatchUps.Should().Be(1);
    }

    // Only a cache with no origin checks the control record of a miss; a cache with one loads the key instead.
    [Theory]
    [InlineData(KeyMoveStates.Preparing, false, false)]
    [InlineData(KeyMoveStates.Preparing, false, true)]
    [InlineData(KeyMoveStates.Preparing, true, false)]
    [InlineData(KeyMoveStates.Preparing, true, true)]
    [InlineData(KeyMoveStates.Switching, false, false)]
    [InlineData(KeyMoveStates.Switching, false, true)]
    [InlineData(KeyMoveStates.Switching, true, false)]
    [InlineData(KeyMoveStates.Switching, true, true)]
    public async Task A_miss_on_the_source_of_a_moving_state_sends_one_command_more_than_before_the_move_only_for_a_cache_with_no_origin(string state, bool hash, bool noOrigin)
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, false, new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Durable = noOrigin, ReadsOnSrc = Count, ReadsOnDst = Count });
        var moving = await rig.UseAsync(state);
        var runtime = rig.Runtime;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, moving.Ep, moving.Id);

        runtime.Current = moving with { State = KeyMoveStates.Off, Direction = None };
        var before = await SentByAsync(() => ReadAsync(rig, hash));
        runtime.Current = moving;
        var during = await SentByAsync(() => ReadAsync(rig, hash));

        (during - before).Should().Be(noOrigin ? 1 : 0);
        runtime.CatchUps.Should().Be(0);

        async Task<int> SentByAsync(Func<Task<string?>> read)
        {
            var at = Volatile.Read(ref sent);
            (await read()).Should().BeNull();
            return Volatile.Read(ref sent) - at;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_no_origin_miss_of_a_node_whose_catch_up_leaves_it_on_the_pending_state_is_not_answered(bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, false, new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = true });
        var copying = await rig.UseAsync(KeyMoveStates.Copying);
        var runtime = rig.Runtime;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, copying.Ep, copying.Id);
        runtime.Current = copying;
        (await SetAsync(rig, hash, "v2")).Should().Be(WriteOutcome.Committed);
        var lagging = Lagging(rig, Behind(copying, KeyMoveStates.Switching, staleDurableView: false));
        var bound = new CatchUpBound(lagging, () => Task.CompletedTask);

        (await bound.ReadOnceAsync(rig, hash, lagging)).Should().Be(Unavailable);

        lagging.CatchUps.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_node_that_read_the_pending_state_answers_until_the_commit_and_then_only_once_the_state_is_durable(bool hash)
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, false, new InstanceMoveRig.RigOptions { ReadsOnSrc = Count, ReadsOnDst = Count });
        var durable = await rig.UseAsync(KeyMoveStates.Copying);
        var runtime = rig.Runtime;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, durable.Ep, durable.Id);
        (await SetAsync(rig, hash, "v1")).Should().Be(WriteOutcome.Committed);
        var bound = new CatchUpBound(runtime, async () => runtime.Current = await rig.Kit.ReadStateAsync());
        var reads = new List<(bool Durable, string? Value, bool Sent)>();
        Exception? failed = null;
        rig.Kit.BeforeExecAsync = async step =>
        {
            // A failure is kept for the end: the kit would replay a step whose hook threw.
            try
            {
                await ReadAtAsync(step);
            }
            catch (Exception ex) when (failed is null)
            {
                failed = ex;
            }
        };

        (await rig.Kit.RunAsync(durable, TwoServerKit.Target(durable, KeyMoveStates.Copied, Fwd) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        rig.Kit.BeforeExecAsync = null;
        failed.Should().BeNull();
        var after = await bound.ReadOnceAsync(rig, hash);

        reads.Should().Equal((false, "v1", true), (false, Unavailable, true), (false, Unavailable, false));
        after.Should().Be("v1");
        runtime.Current!.Durable.Should().BeTrue();
        runtime.CatchUps.Should().Be(3, "each read after the commit reads the state once");

        // The node reads the pending state right after it is written, then reads twice just before it is made durable.
        async Task ReadAtAsync(string step)
        {
            if (failed is not null)
            {
                return;
            }

            if (reads.Count == 0 && step != "dst:transit" && rig.Kit.Trace.Contains("dst:transit"))
            {
                runtime.Current = await rig.Kit.ReadStateAsync();
                await ReadNowAsync();
            }
            else if (step == "dst:durable" && reads.Count == 1)
            {
                await ReadNowAsync();
                await ReadNowAsync();
            }
        }

        async Task ReadNowAsync()
        {
            var before = Volatile.Read(ref sent);
            var value = await bound.ReadOnceAsync(rig, hash);
            reads.Add((runtime.Current!.Durable, value, Volatile.Read(ref sent) != before));
        }
    }

    // The one-copy states that close the writes of a cache with no origin.
    private static bool ClosesWrites(string state, string direction, bool noOrigin) =>
        noOrigin && ((state == KeyMoveStates.Switching && direction == Fwd) || (state == KeyMoveStates.Preparing && direction == Rev));

    // The durable state the row starts from, gated, and a pending state toward the edge's target that has not committed.
    private static async Task<(StateRecord Durable, StateRecord Pending)> PendingAsync(InstanceMoveRig rig, string from, string fromDirection, string to, string toDirection)
    {
        var durable = await rig.UseAsync(from, fromDirection == Rev);
        durable = from == KeyMoveStates.Off ? durable with { Direction = None } : durable;
        var runtime = rig.Runtime;
        runtime.Current = durable;
        runtime.SwitchesGate = false;
        runtime.Gate.Switch(rig.Kit.Group, durable.Ep, durable.Id);
        var pending = durable with
        {
            State = to, Direction = toDirection, Ep = durable.Ep + 1, Id = Pending, Durable = false,
            Prev = StateRecord.FormatPrev(durable.State, durable.Direction, durable.NPop, durable.Ep, durable.Id),
        };
        return (durable, pending);
    }

    // The old durable state, or the pending form of Copying a node read before it was made durable.
    private static StateRecord Behind(StateRecord copying, string from, bool staleDurableView)
    {
        var old = copying with { State = from, Ep = copying.Ep - 1, Id = "older" };
        return staleDurableView ? old : copying with { Durable = false, Prev = StateRecord.FormatPrev(old.State, old.Direction, old.NPop, old.Ep, old.Id) };
    }

    // A second node on the rig's servers whose gate holds the identity it read before Copying.
    private static InstanceMoveRuntimeStub Lagging(InstanceMoveRig rig, StateRecord view)
    {
        var runtime = rig.Runtime;
        var lagging = new InstanceMoveRuntimeStub { Witness = runtime.Witness, Writer = runtime.Writer, Breaker = runtime.Breaker, SwitchesGate = false, Current = view };
        var read = InstanceAdmission.ReadState(view)!;
        lagging.Gate.Switch(rig.Kit.Group, read.Ep, read.Id);
        return lagging;
    }

    private static async Task<WriteOutcome> SetAsync(InstanceMoveRig rig, bool hash, string value) => hash
        ? (await rig.HashClient.SetAsync(Key, new Dictionary<string, Item?> { ["a"] = new Item(value) }, Replace, Ct)).Outcome
        : (await rig.Client.SetAsync(Key, new Item(value), null, Ct)).Outcome;

    private static async Task<WriteOutcome> RemoveAsync(InstanceMoveRig rig, bool hash) => hash
        ? (await rig.HashClient.RemoveAsync(Key, Ct)).Outcome
        : (await rig.Client.RemoveAsync(Key, Ct)).Outcome;

    // The value read, null for a miss, or a marker for a read that could not be answered.
    private static async Task<string?> ReadAsync(InstanceMoveRig rig, bool hash, InstanceMoveRuntimeStub? node = null)
    {
        var client = node is null ? rig.Client : new InstanceMoveClient<Item>(rig.Kit.Group, rig.Cache, key => rig.Kit.LibraryPrefix + key, ItemCodec.Instance, node, rig.Kit.Time, () => InstanceMoveRig.Settle);
        if (hash)
        {
            var hashClient = node is null
                ? rig.HashClient
                : new InstanceMoveHashClient<Item>(
                    rig.Kit.Group, rig.Cache with { MaxHashFields = InstancePromotionOptions.DefaultMaxHashFields }, key => rig.Kit.LibraryPrefix + key, new ItemHashCodec(systemFields: true), node, rig.Kit.Time, () => InstanceMoveRig.Settle);
            var read = await hashClient.ReadAsync(Key, null, Ct);
            return read.Kind switch
            {
                ReadOutcome.Found => read.Fields!["a"]!.Name,
                ReadOutcome.Absent => null,
                _ => Unavailable,
            };
        }

        var value = await client.ReadAsync(Key, Ct);
        return value.Kind switch
        {
            ReadOutcome.Found => value.Value!.Name,
            ReadOutcome.Absent => null,
            _ => Unavailable,
        };
    }

    private static TheoryData<string, string, string, string, bool, bool> EdgeData(Func<string, bool> to)
    {
        var data = new TheoryData<string, string, string, string, bool, bool>();
        foreach (var (from, fromDirection, target, toDirection) in AllEdges.Where(edge => to(edge.To)))
        {
            foreach (var hash in new[] { false, true })
            {
                foreach (var noOrigin in new[] { false, true })
                {
                    data.Add(from, fromDirection, target, toDirection, hash, noOrigin);
                }
            }
        }

        return data;
    }

    // Catches a node up as given; a second catch-up within one read fails the row at once.
    private sealed class CatchUpBound
    {
        private int _inRead;

        public CatchUpBound(InstanceMoveRuntimeStub runtime, Func<Task> catchUp) =>
            runtime.CatchingUp = async () =>
            {
                (++_inRead).Should().Be(1, "a read catches up at most once");
                await catchUp();
            };

        public Task<string?> ReadOnceAsync(InstanceMoveRig rig, bool hash, InstanceMoveRuntimeStub? node = null)
        {
            _inRead = 0;
            return InstanceMoveStageChangeReadTests.ReadAsync(rig, hash, node);
        }
    }

    // The last value a write was acknowledged for; a write the state's program closes leaves it.
    private sealed class Latest
    {
        public string? Value { get; private set; }

        public void Took(WriteOutcome outcome, string? value)
        {
            outcome.Should().BeOneOf(WriteOutcome.Committed, WriteOutcome.NotSent);
            if (outcome == WriteOutcome.Committed)
            {
                Value = value;
            }
        }
    }
}
