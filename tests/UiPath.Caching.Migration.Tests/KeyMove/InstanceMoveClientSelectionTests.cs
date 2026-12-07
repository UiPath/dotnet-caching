using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceMoveClientSelectionTests : RouterTestBase
{
    private const string Group = "g1";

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
    public async Task An_origin_load_while_the_source_breaker_is_open_takes_the_cap_and_one_over_it_runs_no_factory()
    {
        var routed = Routed(version: false);
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, Clock, _ => Task.CompletedTask);
        var runtime = InstanceMoveRuntimeStub.Detached(Clock, source: breaker);
        runtime.Current = Preparing();
        routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => runtime }).Commit();
        breaker.Failed();
        var held = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;

        var first = LoadHeldAsync();
        await entered.Task;
        var second = () => routed.GetOrAddAsync("b", _ => { runs++; return Task.FromResult<Item?>(new Item("b")); }, cancellationToken: Ct).AsTask();

        await second.Should().ThrowAsync<CacheUnavailableException>();
        held.SetResult(new Item("a"));
        (await first)!.Name.Should().Be("a");
        (await routed.GetOrAddAsync("b", _ => Task.FromResult<Item?>(new Item("b")), cancellationToken: Ct))!.Name.Should().Be("b");
        runs.Should().Be(1);

        async Task<Item?> LoadHeldAsync() => await routed.GetOrAddAsync("a", HeldFactory, cancellationToken: Ct);

        Task<Item?> HeldFactory(CancellationToken token)
        {
            runs++;
            entered.SetResult();
            return held.Task;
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

    private static StateRecord Preparing() =>
        new(KeyMoveStates.Preparing, MoverPasses.Forward, 1, "id1", true, 1, string.Empty, null, "items", StateRecord.HashOfCaches("items"), string.Empty, string.Empty, string.Empty, string.Empty);

    private static IInstanceMoveRuntime Ask(List<string> asked, string group, IInstanceMoveRuntime runtime)
    {
        asked.Add(group);
        return runtime;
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

    private sealed class Codecs : IByteCodecCache
    {
        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy) => throw new NotSupportedException();

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();

        public bool TryUnframe(byte[] stored, out FrameInfo info) => throw new NotSupportedException();
    }
}
