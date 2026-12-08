using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClientSourceTests(TwoServerFixture fixture)
{
    private const string Held = "held";

    public static TheoryData<bool, bool> SourceFailsAndOrigins => new()
    {
        { true, false },
        { true, true },
        { false, false },
        { false, true },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(SourceFailsAndOrigins))]
    public async Task A_failed_sample_in_a_two_copy_state_reads_unavailable_and_only_the_source_counts_for_the_breaker(bool sourceFails, bool noOrigin)
    {
        var breaker = Breaker();
        IDatabase Down(IDatabase database) => DatabaseHooks.Failing(database, DatabaseHooks.Down);
        var options = new InstanceMoveRig.RigOptions
        {
            NoOrigin = noOrigin,
            Breaker = breaker,
            ReadsOnSrc = sourceFails ? Down : database => database,
            ReadsOnDst = !sourceFails ? Down : database => database,
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await rig.UseAsync(KeyMoveStates.Copying);

        var read = await rig.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(ReadOutcome.Unavailable);
        breaker.State.Should().Be(sourceFails ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_source_read_that_fails_in_a_one_copy_state_counts_for_the_breaker()
    {
        var breaker = Breaker();
        var options = new InstanceMoveRig.RigOptions { Breaker = breaker, ReadsOnSrc = database => DatabaseHooks.Failing(database, DatabaseHooks.Down) };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await rig.UseAsync(KeyMoveStates.Preparing);

        var read = await rig.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(ReadOutcome.Unavailable);
        breaker.State.Should().Be(SourceBreakerState.Open);
    }

    [Theory]
    [InlineData(false, ReadOutcome.Absent)]
    [InlineData(true, ReadOutcome.Unavailable)]
    public async Task A_two_copy_read_asks_the_breaker_and_sends_nothing_while_it_is_open(bool noOrigin, ReadOutcome expected)
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        var breaker = Breaker();
        var options = new InstanceMoveRig.RigOptions { NoOrigin = noOrigin, Breaker = breaker, ReadsOnSrc = Count, ReadsOnDst = Count };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await rig.UseAsync(KeyMoveStates.Copying);
        breaker.Failed();

        var read = await rig.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(expected);
        Volatile.Read(ref sent).Should().Be(0);
    }

    [Fact]
    public async Task A_two_copy_read_under_a_state_that_is_not_durable_is_unavailable_and_sends_nothing()
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { ReadsOnSrc = Count, ReadsOnDst = Count });
        var state = await rig.UseAsync(KeyMoveStates.Copying);
        rig.Runtime.Current = state with { Durable = false };

        var read = await rig.Client.ReadAsync("k", Ct);

        read.Kind.Should().Be(ReadOutcome.Unavailable);
        Volatile.Read(ref sent).Should().Be(0);
    }

    [Fact]
    public async Task The_origin_cap_counts_while_the_source_connection_is_down_though_the_breaker_is_closed()
    {
        var connected = true;
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 20, SrcDownOriginCap = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask, () => connected);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Preparing);
        var client = rig.Client;

        client.TryEnterOrigin(out var whileConnected).Should().BeTrue();
        connected = false;
        client.TryEnterOrigin(out var first).Should().BeTrue();
        client.TryEnterOrigin(out var second).Should().BeFalse();

        breaker.State.Should().Be(SourceBreakerState.Closed);
        (whileConnected, first, second).Should().Be((false, true, false));
    }

    [Fact]
    public async Task The_origin_cap_does_not_count_once_the_cache_lives_on_the_destination_whatever_the_source_does()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask, () => false);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Done);
        breaker.Failed();

        rig.Client.TryEnterOrigin(out var first).Should().BeTrue();
        rig.Client.TryEnterOrigin(out var second).Should().BeTrue();

        (first, second).Should().Be((false, false));
    }

    [Fact]
    public async Task A_read_does_not_queue_behind_the_replica_wait_of_a_write()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InstanceMoveRig? opened = null;
        RedisKey Gate() => opened!.Data(RecordSide.Src, "gate");
        async Task<bool> Wait(RecordSide side, RedisKey key, CancellationToken token)
        {
            // A blocking command holds the effect connection as a replica wait does, and it is queued before the test reads.
            var blocked = opened!.Raw(RecordSide.Src).ExecuteAsync("BLPOP", Gate(), 0);
            entered.SetResult();
            await blocked;
            return true;
        }

        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Durable = true, ReplicaWait = Wait });
        opened = rig;
        await rig.UseAsync(KeyMoveStates.Preparing);
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, Held), "v0");

        var write = rig.Client.SetAsync("k", new Item("v1"), null, Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        var read = await rig.Client.ReadAsync(Held, Ct);

        read.Kind.Should().Be(ReadOutcome.Found);
        write.IsCompleted.Should().BeFalse();
        await rig.ReadsOn(RecordSide.Src).ListRightPushAsync(Gate(), "go");
        (await write).Outcome.Should().Be(WriteOutcome.Committed);
    }

    private static InstanceSourceBreaker Breaker() =>
        new(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
}
