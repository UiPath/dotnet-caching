using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

// A set cache registered with the router: how it is named and found, the kind its key move cache takes, and the path it is served on.
public sealed class SetRegistrationTests : RouterTestBase
{
    [Fact]
    public async Task A_set_cache_is_found_by_GetSet_only_and_served_at_once_when_no_key_move_names_it()
    {
        var plain = new RecordingSetCache();
        var builder = new RouterBuilder().AddSet(Set("queue", cache: plain));
        await using var router = new Router(NewCore(), builder.Registrations);

        router.GetSet("queue").Should().BeOfType<RoutedSetCache>();
        router.Invoking(r => r.Get<string>("queue")).Should().Throw<InvalidOperationException>();
        router.Invoking(r => r.GetSet("nope")).Should().Throw<KeyNotFoundException>();
        builder.Invoking(b => b.AddSet(Set("queue"))).Should().Throw<ArgumentException>().WithMessage("*already registered*");
        (await router.GetSet("queue").CountAsync<string>("k", Ct)).Should().Be(0, "the library has not started, and the cache does not wait for it");
        plain.Calls.Should().Equal("CountAsync");
    }

    [Fact]
    public void A_set_cache_of_a_key_move_group_takes_the_set_kind_and_stays_out_of_the_key_space()
    {
        var (services, redis) = RealSetCache.Create(RealSetCache.DeadConnection, "sets");
        using var app = services;
        var setup = new RouterBuilder()
            .AddSet(Set("queue", group: "g1", cache: redis))
            .UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Move("queue")))
            .BuildKeyMove()!;

        setup.Caches.Single(c => c.Name == "queue").Kind.Should().Be(KeyMoveKind.Set);
        setup.KeySpace.Patterns("g1", MoveSide.InPlace).Should().BeEmpty("a set is never scanned, swept or purged");
    }

    [Fact]
    public void A_set_cache_that_joins_a_key_move_must_be_the_redis_only_one()
    {
        var builder = new RouterBuilder()
            .AddSet(Set("queue", group: "g1"))
            .UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Move("queue")));

        builder.Invoking(b => b.BuildKeyMove()).Should().Throw<NotSupportedException>().WithMessage("*'queue'*RedisSetCache*");
    }

    [Fact]
    public async Task A_set_cache_the_key_move_names_refuses_calls_until_the_library_is_up_and_then_takes_the_drain_switch()
    {
        var (services, redis) = RealSetCache.Create(RealSetCache.DeadConnection, "sets");
        using var app = services;
        var plain = new RecordingSetCache();
        var bound = new RoutedSetCache(NewCore(), Set("queue", cache: redis), moves: true);
        var unbound = new RoutedSetCache(NewCore(), Set("other", cache: plain), moves: false);
        await FluentActions.Awaiting(async () => await bound.CountAsync<string>("k", Ct)).Should().ThrowAsync<CacheUnavailableException>();
        unbound.Library.Should().BeSameAs(plain, "a cache the key move setup does not name is served at once");

        var cache = new KeyMoveCache("queue", "g", false, false, false, null, "l*", k => "l:" + k, k => k, "n*", k => "n:" + k, k => k, Kind: KeyMoveKind.Set);
        var parts = Parts(new FakeMigrationCache()) with { Binder = new KeyMoveBinder(new Strings(), new Strings(), [cache]), KeyMove = new StubPlane("g", new EpochGate()) };
        bound.Prepare(parts).Commit();
        unbound.Prepare(parts).Commit();

        bound.Library.Should().BeOfType<KeyMoveSetClient>();
        unbound.Library.Should().BeSameAs(plain);
        await FluentActions.Awaiting(async () => await bound.ClearAsync(Ct)).Should().ThrowAsync<NotSupportedException>();
    }

    private static RouterSetCacheRegistration Set(string name, string group = "g", ISetCache? cache = null) => new()
    {
        Name = name,
        Group = group,
        Cache = cache ?? new RecordingSetCache(),
        RedisKey = key => $"l:{name}:{key}",
    };

    private static KeyMoveCacheRegistration Move(string name) => new()
    {
        Name = name,
        Group = "g1",
        InPlacePattern = $"l:{name}:*",
        ParseInPlaceKey = key => key.StartsWith($"l:{name}:", StringComparison.Ordinal) ? key[(3 + name.Length)..] : null,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", name),
    };

    private RouterCore NewCore() => new(Clock, TestSettings.Of(_ => true), NullLogger.Instance);

    private sealed class Stage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    private sealed class Strings : IByteCodecCache
    {
        public bool CachesNulls => false;

        public byte[] Encode<T>(T value, CachePolicy? policy) => throw new NotSupportedException();

        public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => throw new NotSupportedException();

        public bool TryUnframe(byte[] stored, out FrameInfo info) => throw new NotSupportedException();
    }
}
