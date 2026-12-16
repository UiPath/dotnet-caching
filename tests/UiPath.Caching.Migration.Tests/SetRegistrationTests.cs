using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;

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

    [Fact]
    public async Task A_set_cache_built_by_its_factory_is_made_when_the_router_is_and_served_like_one_given_at_once()
    {
        var plain = new RecordingSetCache();
        var builder = new RouterBuilder().AddSet(Unbuilt("queue"), _ => plain);
        builder.Invoking(b => new Router(NewCore(), b.Registrations)).Should().Throw<InvalidOperationException>().WithMessage("*'queue'*factory*");

        builder.ResolveSets(new ServiceCollection().BuildServiceProvider());
        await using var router = new Router(NewCore(), builder.Registrations);

        (await router.GetSet("queue").CountAsync<string>("k", Ct)).Should().Be(0);
        plain.Calls.Should().Equal("CountAsync");
        builder.Invoking(b => b.AddSet(Set("other"), _ => plain)).Should().Throw<ArgumentException>().WithMessage("*'other'*both a Cache and a factory*");
        new RouterBuilder().AddSet(Unbuilt("lazy"), _ => null!).Invoking(b => b.ResolveSets(new ServiceCollection().BuildServiceProvider())).Should().Throw<InvalidOperationException>().WithMessage("*'lazy'*no cache*");
    }

    [Fact]
    public void A_factory_set_cache_that_joins_a_key_move_must_be_the_redis_only_one_when_the_router_is_made()
    {
        var builder = new RouterBuilder()
            .AddSet(Unbuilt("queue", group: "g1"), _ => new RecordingSetCache())
            .UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Move("queue")));
        builder.BuildKeyMove().Should().NotBeNull("the factory has not run yet");

        builder.Invoking(b => b.ResolveSets(new ServiceCollection().BuildServiceProvider())).Should().Throw<NotSupportedException>().WithMessage("*'queue'*RedisSetCache*");
    }

    [Fact]
    public void A_set_cache_that_already_keys_the_new_side_still_binds_its_client_which_knows_it()
    {
        var (services, redis) = RealSetCache.Create(RealSetCache.DeadConnection, "sets");
        using var app = services;
        var bound = new RoutedSetCache(NewCore(), Set("queue", cache: redis), moves: true);
        var cache = new KeyMoveCache("queue", "g", false, false, false, null, "n*", k => "n:" + k, k => k, "n*", k => "n:" + k, k => k, Kind: KeyMoveKind.Set);
        var parts = Parts(new FakeMigrationCache()) with { Binder = new KeyMoveBinder(new Strings(), new Strings(), [cache]), KeyMove = new StubPlane("g", new EpochGate()) };

        bound.Prepare(parts).Commit();

        cache.KeysOnNewSide.Should().BeTrue();
        bound.Library.Should().BeOfType<KeyMoveSetClient>("it is served plain only once the group is done");
    }

    [Theory]
    [InlineData("a@b")]
    [InlineData("a=b")]
    public void A_set_group_name_that_cannot_be_a_token_is_refused(string group)
    {
        var builder = new RouterBuilder();

        builder.Invoking(b => b.AddSet(Set("queue", group: group))).Should().Throw<ArgumentException>().WithMessage("*'" + group + "'*");
    }

    [Fact]
    public void A_set_group_name_with_dots_dashes_and_colons_is_accepted() =>
        new RouterBuilder().AddSet(Set("queue", group: "tenant-1.folders:v2")).Should().NotBeNull();

    private static RouterSetCacheRegistration Unbuilt(string name, string group = "g") => new()
    {
        Name = name,
        Group = group,
        RedisKey = key => $"l:{name}:{key}",
    };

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
