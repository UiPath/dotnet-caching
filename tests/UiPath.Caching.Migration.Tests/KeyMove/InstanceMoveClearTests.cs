using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceMoveClearTests : RouterTestBase
{
    private const string Group = "g1";

    private readonly FakeBus _destination = new();
    private readonly InstanceListening _listening = new();
    private readonly FakeBackend _source;

    public InstanceMoveClearTests()
    {
        _source = new FakeBackend([], Clock);
    }

    public static TheoryData<string, string, string> ScanOrders => new()
    {
        { KeyMoveStates.Preparing, MoverPasses.Forward, "Src,Dst" },
        { KeyMoveStates.Copying, MoverPasses.Forward, "Src,Dst" },
        { KeyMoveStates.Done, MoverPasses.Forward, "Src,Dst" },
        { KeyMoveStates.Copying, MoverPasses.Reverse, "Dst,Src" },
    };

    [Theory]
    [MemberData(nameof(ScanOrders))]
    public async Task A_clear_scans_the_side_the_data_leaves_first(string state, string direction, string order)
    {
        var runtime = Runtime(InstanceStates.Record(state, 3, direction: direction));

        await ClearAsync(Client(runtime), runtime);

        runtime.Scanned.Select(side => side.ToString()).Should().Equal(order.Split(','));
    }

    [Fact]
    public async Task A_clear_after_the_sweep_scans_the_destination_alone()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Done, 3, swept: "id"));

        await ClearAsync(Client(runtime), runtime);

        runtime.Scanned.Should().Equal(RecordSide.Dst);
    }

    [Theory]
    [InlineData(KeyMoveStates.Switching, MoverPasses.Forward)]
    [InlineData(KeyMoveStates.Preparing, MoverPasses.Reverse)]
    public async Task A_state_that_closes_the_deletes_refuses_the_clear_before_any_event(string state, string direction)
    {
        var runtime = Runtime(InstanceStates.Record(state, 3, direction: direction));
        runtime.Keys[RecordSide.Src] = ["a"];
        var routed = Attach(runtime, noOrigin: true);

        var clear = () => routed.ClearAsync(Ct).AsTask();

        await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'items'*deletes of a cache with no origin are closed*");
        Invalidations(Bus).Should().Be(0);
        Invalidations(_destination).Should().Be(0);
        runtime.Scanned.Should().BeEmpty();
    }

    [Fact]
    public async Task The_first_delete_that_is_not_proven_stops_the_clear()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.Keys[RecordSide.Src] = ["a", "b"];
        runtime.Keys[RecordSide.Dst] = ["c"];
        runtime.AdmitsLeft = 1;

        var clear = () => ClearAsync(Client(runtime), runtime);

        await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'items'*a key delete was not proven*");
        runtime.Yielded.Should().Be(2, "the source's keys make one batch");
        runtime.Scanned.Should().Equal(RecordSide.Src);
    }

    [Fact]
    public async Task A_scan_that_fails_on_an_instance_makes_the_clear_unavailable()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.ScanFails = new RedisException("down");

        var clear = () => ClearAsync(Client(runtime), runtime);

        (await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'items'*scan or delete failed*")).WithInnerException<RedisException>();
    }

    [Fact]
    public async Task A_clear_that_outlives_its_scan_budget_times_out()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.Block = new TaskCompletionSource().Task;
        var routed = Attach(runtime);

        var clear = routed.ClearAsync(Ct).AsTask();
        Clock.Advance(TimeSpan.FromMinutes(5));

        await FluentActions.Awaiting(() => clear).Should().ThrowAsync<TimeoutException>().WithMessage("*'items'*did not finish in time*");
    }

    [Fact]
    public async Task A_budget_that_runs_out_during_a_delete_times_the_clear_out()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.Keys[RecordSide.Src] = ["a"];
        runtime.AdmitsLeft = 1;
        runtime.OnScan = _ => Clock.Advance(TimeSpan.FromMinutes(5));
        var routed = Attach(runtime);

        var clear = () => routed.ClearAsync(Ct).AsTask();

        await clear.Should().ThrowAsync<TimeoutException>().WithMessage("*'items'*did not finish in time*");
    }

    [Fact]
    public async Task A_caller_that_cancels_during_a_delete_sees_the_clear_cancelled()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.Keys[RecordSide.Src] = ["a"];
        runtime.AdmitsLeft = 1;
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        runtime.OnScan = _ => caller.Cancel();
        var routed = Attach(runtime);

        var clear = () => routed.ClearAsync(caller.Token).AsTask();

        await clear.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public void A_cache_is_subscribed_only_while_its_destination_topic_is_too()
    {
        var routed = Attach(Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3)));
        routed.IsSubscribed.Should().BeTrue();

        _destination.Subscribed = false;

        routed.IsSubscribed.Should().BeFalse();
        Bus.Subscribed.Should().BeTrue();
    }

    [Theory]
    [InlineData(MoverPasses.Reverse, 3L)]
    [InlineData(MoverPasses.Forward, 4L)]
    public async Task A_move_that_turns_or_restarts_during_the_clear_makes_it_unavailable(string direction, long moveId)
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.OnScan = side =>
        {
            if (side == RecordSide.Src)
            {
                runtime.Inner.Current = InstanceStates.Record(KeyMoveStates.Copying, 4, direction: direction) with { MoveId = moveId };
            }
        };

        var clear = () => ClearAsync(Client(runtime), runtime);

        await clear.Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'items'*move changed*");
        runtime.Scanned.Should().Equal(RecordSide.Src);
    }

    [Fact]
    public async Task A_step_of_the_same_move_during_the_clear_lets_it_finish()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        runtime.OnScan = _ => runtime.Inner.Current = InstanceStates.Record(KeyMoveStates.Copied, 4);

        await ClearAsync(Client(runtime), runtime);

        runtime.Scanned.Should().Equal(RecordSide.Src, RecordSide.Dst);
    }

    [Fact]
    public async Task A_routed_clear_holds_a_unit_that_keeps_a_newer_state_from_being_acknowledged()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        var older = -1;
        runtime.OnScan = side =>
        {
            if (side == RecordSide.Dst)
            {
                runtime.Inner.Gate.Switch(Group, 9, "next");
                older = runtime.Inner.Gate.OlderUnits(Group);
            }
        };
        var routed = Attach(runtime);

        await routed.ClearAsync(Ct);

        older.Should().BePositive();
        runtime.Inner.Gate.OlderUnits(Group).Should().Be(0);
    }

    [Fact]
    public async Task A_runtime_with_no_key_scan_makes_the_clear_unavailable()
    {
        var runtime = InstanceMoveRuntimeStub.Detached(Clock);
        runtime.Current = InstanceStates.Record(KeyMoveStates.Copying, 3);

        var client = Client(runtime);

        var clear = () => client.StartClear(client.AdmitClear());

        clear.Should().Throw<CacheUnavailableException>().WithMessage("*'items'*key scan*");
    }

    [Fact]
    public void A_node_with_no_state_cannot_clear()
    {
        var client = Client(Runtime(null));

        var clear = () => client.StartClear(client.AdmitClear());

        clear.Should().Throw<CacheUnavailableException>().WithMessage("*'items'*no state*");
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Forward, 2, 2)]
    [InlineData(KeyMoveStates.Copying, MoverPasses.Reverse, 2, 2)]
    [InlineData(KeyMoveStates.Done, MoverPasses.Forward, 0, 2)]
    public async Task A_routed_clear_announces_both_events_on_the_instances_the_state_publishes_on(string state, string direction, int onSource, int onDestination)
    {
        var runtime = Runtime(InstanceStates.Record(state, 3, direction: direction));
        var routed = Attach(runtime);

        await routed.ClearAsync(Ct);

        Invalidations(Bus).Should().Be(onSource);
        Invalidations(_destination).Should().Be(onDestination);
        _source.Clears.Should().Be(0);
        runtime.Scanned.Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_routed_clear_in_off_clears_the_source_and_publishes_there_alone()
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Off, 3, direction: "none"));
        var older = -1;
        _source.BeforeClear = () =>
        {
            runtime.Inner.Gate.Switch(Group, 9, "start");
            older = runtime.Inner.Gate.OlderUnits(Group);
            return Task.CompletedTask;
        };
        var routed = Attach(runtime);

        await routed.ClearAsync(Ct);

        older.Should().Be(1, "a move that starts during the source clear waits for it");
        _source.Clears.Should().Be(1);
        Invalidations(Bus).Should().BePositive();
        Invalidations(_destination).Should().Be(0);
        runtime.Scanned.Should().BeEmpty();
    }

    [Fact]
    public async Task A_routed_clear_with_no_known_state_fails_before_any_event()
    {
        var routed = Attach(Runtime(null));

        var clear = () => routed.ClearAsync(Ct).AsTask();

        await clear.Should().ThrowAsync<CacheUnavailableException>();
        Invalidations(Bus).Should().Be(0);
        Invalidations(_destination).Should().Be(0);
    }

    [Fact]
    public async Task The_destination_clear_event_does_not_wait_for_the_source_event()
    {
        var routed = Attach(Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3)));
        Bus.Hold = new TaskCompletionSource();

        var clear = routed.ClearAsync(Ct).AsTask();

        Invalidations(_destination).Should().Be(1, "the source's event is still held");
        clear.IsCompleted.Should().BeFalse();
        Bus.Hold.SetResult();
        await clear;
        Invalidations(Bus).Should().BePositive();
    }

    [Fact]
    public async Task The_removals_of_a_cache_on_an_instance_move_are_not_merged()
    {
        var routed = Attach(Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3)));
        Bus.Hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var sends = Enumerable.Range(0, 4).Select(n => routed.AnnounceOnceAsync($"k{n}").AsTask()).ToArray();

        Bus.Attempts.Should().Be(4, "each removal is published as it comes, where a merger would hold three of them behind the first");
        Bus.Hold.SetResult();
        (await Task.WhenAll(sends).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
        Bus.Events.Select(e => e.Type).Should().Equal(Enumerable.Repeat(KnownEventTypes.CacheRemoved, 4));
    }

    [Theory]
    [InlineData(2, 2)]
    [InlineData(65, 64)]
    public async Task The_deletes_of_a_batch_are_all_sent_before_any_answers(int keys, int together)
    {
        var writes = InstanceMoveRuntimeStub.Database<Holding>();
        var held = (Holding)(object)writes;
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Done, 3, swept: "id"), writes);
        runtime.Keys[RecordSide.Dst] = [.. Enumerable.Range(0, keys).Select(n => $"k{n}")];

        var clear = ClearAsync(Client(runtime), runtime);

        held.Waiting.Should().Be(together, "a batch sends all its deletes at once, at most 64");
        held.Gate.SetResult();
        await clear;
        held.Calls.Should().Be(keys);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peers_clear_takes_back_the_fills_that_landed_after_it(bool onDestination)
    {
        var runtime = Runtime(InstanceStates.Record(KeyMoveStates.Copying, 3));
        var routed = Attach(runtime);
        routed.StoredFills!.Add("k", won: true);
        var topic = (onDestination ? _destination : Bus).For(new Uri("urn:peer")).Create(RouterTopics.Of(RouterTopics.EventName("items", null)));

        await topic.PublishAsync(
            new CacheEvent { Id = "1", Source = new Uri("urn:peer"), Type = KnownEventTypes.TopicInvalidated, Data = new CacheEventData(KnownFieldNames.AllKeys) },
            Ct);

        routed.StoredFills.Count.Should().Be(0, "its undo has begun");
    }

    private static int Invalidations(FakeBus bus) =>
        bus.Events.Count(e => e.Type == KnownEventTypes.TopicInvalidated);

    private static Task ClearAsync(InstanceMoveClient<Item> client, ScanningRuntime runtime)
    {
        var started = client.StartClear(runtime.Admit(Group));
        return client.ClearAsync(started, Ct);
    }

    private static ScanningRuntime Runtime(StateRecord? state, IDatabase? writes = null)
    {
        var inner = InstanceMoveRuntimeStub.Detached(new ManualTimeProvider(DateTimeOffset.UnixEpoch), writes: writes);
        inner.Current = state;
        return new ScanningRuntime(inner);
    }

    private InstanceMoveClient<Item> Client(IInstanceMoveRuntime runtime, bool noOrigin = false) =>
        new(Group, new InstanceMoveCacheRequirements("items", NoOrigin: noOrigin), key => "lib:n:" + key, ItemCodec.Instance, runtime, Clock, () => TimeSpan.FromSeconds(30));

    private RoutedCache<Item> Attach(IInstanceMoveRuntime runtime, bool noOrigin = false)
    {
        var routed = Routed(noOrigin);
        var parts = Parts(new FakeMigrationCache()) with
        {
            InstanceMoves = _ => runtime,
            InstanceTransports = _ => new InstanceTransport(_destination.For(new Uri("urn:self")), _listening),
        };
        routed.Prepare(parts).Commit();
        return routed;
    }

    private RoutedCache<Item> Routed(bool noOrigin = false)
    {
        var registration = new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = Group,
            Source = _source,
            RedisKey = key => key,
            KeyMove = new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, key => key, key => "lib:n:" + key, noOrigin),
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        return new RoutedCache<Item>(core, registration);
    }

    // A writer's database whose every call waits on one gate, then answers the default; it counts the calls and those still waiting.
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Performance", "CA1852", Justification = "DispatchProxy.Create rejects a sealed proxy type.")]
    internal class Holding : InstanceMoveRuntimeStub.Inert
    {
        private static readonly MethodInfo HeldOf = typeof(Holding).GetMethod(nameof(HeldAsync), BindingFlags.NonPublic | BindingFlags.Instance)!;
        private int _calls;
        private int _waiting;

        public TaskCompletionSource Gate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int Calls => Volatile.Read(ref _calls);

        public int Waiting => Volatile.Read(ref _waiting);

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.ReturnType is { IsGenericType: true } type && type.GetGenericTypeDefinition() == typeof(Task<>)
                ? HeldOf.MakeGenericMethod(type.GetGenericArguments()[0]).Invoke(this, null)
                : base.Invoke(targetMethod, args);

        private async Task<T?> HeldAsync<T>()
        {
            Interlocked.Increment(ref _calls);
            Interlocked.Increment(ref _waiting);
            await Gate.Task;
            Interlocked.Decrement(ref _waiting);
            return default;
        }
    }

    // The stub's state and parts, with a key scan that hands each side's listed keys and records the sides it was asked for.
    private sealed class ScanningRuntime(InstanceMoveRuntimeStub inner) : IInstanceMoveRuntime, IInstanceKeyScan
    {
        public InstanceMoveRuntimeStub Inner => inner;

        public List<RecordSide> Scanned { get; } = [];

        public int Yielded { get; private set; }

        public Action<RecordSide>? OnScan { get; set; }

        public Exception? ScanFails { get; set; }

        public Task? Block { get; set; }

        /// <summary>The admissions still granted; null grants every one, and a refused one leaves a delete not proven.</summary>
        public int? AdmitsLeft { get; set; }

        public Dictionary<RecordSide, string[]> Keys { get; } = new() { [RecordSide.Src] = [], [RecordSide.Dst] = [] };

        public InstanceWitness Witness => inner.Witness;

        public InstanceWriter Writer => inner.Writer;

        public InstanceSourceBreaker Breaker => inner.Breaker;

        public InstanceFenceClock Fences => inner.Fences;

        public InstancePromotionOptions Promotion => inner.Promotion;

        public StateRecord? State(string group) => inner.State(group);

        public bool Unanswered(string group) => inner.Unanswered(group);

        public InstanceCommitCheck CommitCheck(string group) => inner.CommitCheck(group);

        public bool ControlsAgree(string group, string id) => inner.ControlsAgree(group, id);

        public KeyMoveData DataOf(RecordSide side) => inner.DataOf(side);

        public TimeSpan WriteWait(string group) => inner.WriteWait(group);

        public InstanceAdmission? AdmitRead(string group) => inner.AdmitRead(group);

        public Task CatchUpAsync(string group, CancellationToken cancellationToken) => inner.CatchUpAsync(group, cancellationToken);

        public InstanceAdmission? Admit(string group)
        {
            if (AdmitsLeft is { } left)
            {
                if (left == 0)
                {
                    return null;
                }

                AdmitsLeft = left - 1;
            }

            return inner.Admit(group);
        }

        public async IAsyncEnumerable<string> KeysAsync(string group, string cacheId, RecordSide side, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            Scanned.Add(side);
            OnScan?.Invoke(side);
            if (ScanFails is { } failure)
            {
                throw failure;
            }

            if (Block is { } block)
            {
                await block.WaitAsync(cancellationToken);
            }

            foreach (var key in Keys[side])
            {
                Yielded++;
                yield return key;
            }

            await Task.CompletedTask;
        }
    }
}
