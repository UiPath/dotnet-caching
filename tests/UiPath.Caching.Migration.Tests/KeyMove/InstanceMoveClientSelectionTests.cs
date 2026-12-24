using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceMoveClientSelectionTests : RouterTestBase
{
    private const string Group = "g1";

    private static readonly TimeSpan SourceTimeout = TimeSpan.FromSeconds(30);

    // Longer than the wait for a slot: the breaker starts no probe and stays open while a load waits.
    private static readonly TimeSpan OpenFor = TimeSpan.FromMinutes(5);

    [Fact]
    public void A_cache_whose_group_has_an_instance_move_runtime_runs_the_instance_move_client()
    {
        var routed = Routed(version: false);
        var runtime = InstanceMoveRuntimeStub.Detached(Clock);
        var asked = new List<string>();

        routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = group => Ask(asked, group, runtime) }).Commit();

        routed.Library.Should().BeOfType<InstanceMoveClient<Item>>();
        asked.Should().Equal(Group);
    }

    [Fact]
    public void A_cache_with_no_runtime_keeps_the_plain_client()
    {
        var withoutHook = Routed(version: false);
        var withEmptyHook = Routed(version: false);

        withoutHook.Prepare(Parts(new FakeMigrationCache())).Commit();
        withEmptyHook.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => null }).Commit();

        withoutHook.Library.Should().NotBeOfType<InstanceMoveClient<Item>>();
        withEmptyHook.Library.Should().NotBeOfType<InstanceMoveClient<Item>>();
    }

    [Fact]
    public void A_versioned_cache_with_an_instance_move_is_refused_when_its_client_is_built()
    {
        var routed = Routed(version: true);

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) });

        prepare.Should().Throw<NotSupportedException>().WithMessage("*'items'*versioned*");
    }

    [Fact]
    public void A_cache_with_an_instance_move_and_no_binding_is_refused_when_its_client_is_built()
    {
        var routed = Routed(version: false, bound: false);

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) });

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*'items'*no key move binding*");
    }

    [Fact]
    public void A_runtime_whose_witness_and_writer_share_a_connection_is_refused_when_the_client_is_built()
    {
        var routed = Routed(version: false);

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock, sharedConnection: true) });

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*reads and the effects*one connection*own multiplexer*");
    }

    [Fact]
    public void A_group_with_an_instance_move_and_an_in_place_key_move_plane_is_refused_when_the_client_is_built()
    {
        var routed = Routed(version: false, moveManaged: true);
        var plane = new StubPlane(Group, new EpochGate());

        var prepare = () => routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = plane, InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) });

        prepare.Should().Throw<InvalidOperationException>().WithMessage("*'items'*instance move*moves its keys in place*");
    }

    [Fact]
    public void A_cache_outside_the_key_move_groups_builds_beside_a_key_move_plane()
    {
        var routed = Routed(version: false);

        routed.Prepare(Parts(new FakeMigrationCache()) with { KeyMove = new StubPlane(Group, new EpochGate()), InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) }).Commit();

        routed.Library.Should().BeOfType<InstanceMoveClient<Item>>();
    }

    [Fact]
    public async Task An_origin_load_while_the_source_breaker_is_open_takes_the_cap_and_one_over_it_waits_for_a_slot()
    {
        var routed = OverTheCap(out _);
        var held = new HeldLoad(routed, Ct);
        var runs = 0;
        var first = held.StartAsync();
        await held.Entered;
        var timers = Clock.TimersCreated;

        var second = routed.GetOrAddAsync("b", _ => { runs++; return Task.FromResult<Item?>(new Item("b")); }, cancellationToken: Ct).AsTask();

        // A load that does not wait ends at once. The first load ends before any assertion, so a failing row does not leave the second waiting.
        await Task.WhenAny(second, Clock.WhenTimersCreatedAsync(timers));
        var waited = !second.IsCompleted && runs == 0;
        held.Release();
        (await first)!.Name.Should().Be("a");
        (await second)!.Name.Should().Be("b");
        waited.Should().BeTrue("a load over the cap waits for a slot and runs no factory meanwhile");
        runs.Should().Be(1);
    }

    [Fact]
    public async Task An_origin_load_that_gets_no_slot_within_the_source_timeout_runs_over_the_cap_and_is_counted()
    {
        using var meters = new MeterCollector("items");
        var routed = OverTheCap(out _);
        var held = new HeldLoad(routed, Ct);
        var first = held.StartAsync();
        await held.Entered;
        var timers = Clock.TimersCreated;

        var second = routed.GetOrAddAsync("b", _ => Task.FromResult<Item?>(new Item("b")), cancellationToken: Ct).AsTask();

        // A load that does not wait ends at once, and the count below fails the row.
        await Task.WhenAny(second, Clock.WhenTimersCreatedAsync(timers));
        Clock.Advance(SourceTimeout);

        // The slot stays held until the second load ends: a slot freed while the timed out wait is still queued is handed to it.
        var made = await second;
        held.Release();
        (await first)!.Name.Should().Be("a");
        made!.Name.Should().Be("b");
        meters.Count(RouterTelemetry.RouterOriginOverCap).Should().Be(1);
    }

    [Fact]
    public async Task A_caller_that_cancels_while_its_load_waits_for_a_slot_gets_its_cancellation_and_takes_no_slot()
    {
        using var meters = new MeterCollector("items");
        var routed = OverTheCap(out var breaker);
        var held = new HeldLoad(routed, Ct);
        var runs = 0;
        var first = held.StartAsync();
        await held.Entered;
        var timers = Clock.TimersCreated;
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var second = routed.GetOrAddAsync("b", _ => { runs++; return Task.FromResult<Item?>(new Item("b")); }, cancellationToken: caller.Token).AsTask();
        await Task.WhenAny(second, Clock.WhenTimersCreatedAsync(timers));

        // The wait ends with the timeout at the latest, so a wait that does not see the caller's token cannot leave the row waiting.
        await caller.CancelAsync();
        Clock.Advance(SourceTimeout);
        var thrown = await Record.ExceptionAsync(() => second);
        held.Release();
        (await first)!.Name.Should().Be("a");

        thrown.Should().BeAssignableTo<OperationCanceledException>("the caller cancelled: its load does not run over the cap");
        runs.Should().Be(0);
        meters.Count(RouterTelemetry.RouterOriginOverCap).Should().Be(0);
        breaker.TryEnterOrigin().Should().BeTrue("the cancelled wait took no slot");
        breaker.TryEnterOrigin().Should().BeFalse("the cap is one");
        breaker.ExitOrigin();
    }

    [Fact]
    public async Task A_batch_over_the_cap_waits_once_for_its_generator_and_stores_each_made_value_without_a_slot()
    {
        using var meters = new MeterCollector("items");
        var routed = OverTheCap(out _);
        var held = new HeldLoad(routed, Ct);
        var generated = 0;
        var first = held.StartAsync();
        await held.Entered;
        var timers = Clock.TimersCreated;

        var batch = LoadBatchAsync();
        await Task.WhenAny(batch, Clock.WhenTimersCreatedAsync(timers));
        Clock.Advance(SourceTimeout);

        // The breaker is still open, so a store that waits for a slot starts a second timer. The first load ends before any assertion, so a failing row does not leave the batch waiting.
        await Task.WhenAny(batch, Clock.WhenTimersCreatedAsync(timers + 1));
        var stored = batch.IsCompleted;
        held.Release();
        (await first)!.Name.Should().Be("a");
        (await batch).Select(pair => pair.Value!.Name).Should().Equal("b", "c");
        stored.Should().BeTrue("a value that is already made is stored without an origin slot");
        generated.Should().Be(1);
        meters.Count(RouterTelemetry.RouterOriginOverCap).Should().Be(1);

        async Task<KeyValuePair<string, Item?>[]> LoadBatchAsync() =>
            await ((ICache<Item>)routed).GetOrAddAsync([KeyValuePair.Create(new CacheKey("b"), "b"), KeyValuePair.Create(new CacheKey("c"), "c")], Generate, Ct);

        Task<KeyValuePair<string, Item?>[]> Generate(string[] states, CancellationToken token)
        {
            generated++;
            return Task.FromResult(states.Select(state => KeyValuePair.Create(state, (Item?)new Item(state))).ToArray());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void The_binder_hands_the_at_most_once_declaration_of_the_cache_to_its_binding(bool atMostOnce)
    {
        var cache = new KeyMoveCache("items", Group, atMostOnce, atMostOnce, false, null, "*", key => key, key => key, "*", key => key, key => key);
        var binder = new KeyMoveBinder(new Codecs(), new Codecs(), [cache]);

        binder.Bind<Item>("items")!.AtMostOnce.Should().Be(atMostOnce);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void The_binder_hands_the_durable_and_hard_expiry_declarations_of_the_cache_to_its_binding_and_the_client(bool durable, bool hardExpiry)
    {
        var cache = new KeyMoveCache("items", Group, false, false, false, null, "*", key => key, key => key, "*", key => key, key => key) { Durable = durable, HardExpiry = hardExpiry };
        var binder = new KeyMoveBinder(new Codecs(), new Codecs(), [cache]);
        var routed = Routed(version: false, bound: false);

        routed.Prepare(Parts(new FakeMigrationCache()) with { Binder = binder, InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) }).Commit();

        var binding = binder.Bind<Item>("items")!;
        (binding.Durable, binding.HardExpiry).Should().Be((durable, hardExpiry));
        var requirements = ((InstanceMoveClient<Item>)routed.Library).Requirements;
        (requirements.Durable, requirements.HardExpiry).Should().Be((durable, hardExpiry));
    }

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, false, false)]
    public void The_client_takes_the_refill_and_claim_declarations_of_the_cache(bool noOrigin, bool atMostOnce, bool acceptRefill)
    {
        var cache = new KeyMoveCache("items", Group, noOrigin, atMostOnce, acceptRefill, null, "*", key => key, key => key, "*", key => key, key => key);
        var binder = new KeyMoveBinder(new Codecs(), new Codecs(), [cache]);
        var routed = Routed(version: false, bound: false);

        routed.Prepare(Parts(new FakeMigrationCache()) with { Binder = binder, InstanceMoves = _ => InstanceMoveRuntimeStub.Detached(Clock) }).Commit();

        var requirements = ((InstanceMoveClient<Item>)routed.Library).Requirements;
        (requirements.NoOrigin, requirements.AtMostOnce, requirements.AcceptRefill).Should().Be((noOrigin, atMostOnce, acceptRefill));
    }

    private static StateRecord Preparing() =>
        new(KeyMoveStates.Preparing, MoverPasses.Forward, 1, "id1", true, 1, string.Empty, null, "items", StateRecord.HashOfCaches("items"), string.Empty, string.Empty, string.Empty, string.Empty);

    private static IInstanceMoveRuntime Ask(List<string> asked, string group, IInstanceMoveRuntime runtime)
    {
        asked.Add(group);
        return runtime;
    }

    // A cache between two servers whose source is down, with room for one origin load.
    private RoutedCache<Item> OverTheCap(out InstanceSourceBreaker breaker)
    {
        var routed = Routed(version: false);
        breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1, SrcDownOpenFor = OpenFor }, Clock, _ => Task.CompletedTask);
        var runtime = InstanceMoveRuntimeStub.Detached(Clock, source: breaker);
        runtime.Current = Preparing();
        routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => runtime }).Commit();
        breaker.Failed();
        return routed;
    }

    private RoutedCache<Item> Routed(bool version, bool bound = true, bool moveManaged = false)
    {
        var format = new SegmentVersionFormat("l:", ":");
        var registration = new RouterCacheRegistration<Item>
        {
            Name = "items",
            Group = Group,
            Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
            RedisKey = key => version ? format.Format(key, SegmentVersionFormat.Of("v2")) : key,
            StandardKeyFormat = version ? format : null,
            KeyMove = bound ? new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, key => key, key => "lib:n:" + key, false) : null,
            Version = version ? () => "v2" : null,
            PreviousVersion = version ? "v1" : null,
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
        return version ? new RoutedCache<Item>(core, registration, "v2", moveManaged) : new RoutedCache<Item>(core, registration, moveManaged: moveManaged);
    }

    // One origin load that holds its slot until it is released.
    private sealed class HeldLoad(RoutedCache<Item> routed, CancellationToken token)
    {
        private readonly TaskCompletionSource<Item?> _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;

        public async Task<Item?> StartAsync() =>
            await routed.GetOrAddAsync(
                "a",
                _ =>
                {
                    _entered.SetResult();
                    return _held.Task;
                },
                cancellationToken: token);

        public void Release() => _held.SetResult(new Item("a"));
    }

    private sealed class Codecs : IByteCodecCache
    {
        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy) => throw new NotSupportedException();

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();

        public bool TryUnframe(byte[] stored, out FrameInfo info) => throw new NotSupportedException();
    }
}
