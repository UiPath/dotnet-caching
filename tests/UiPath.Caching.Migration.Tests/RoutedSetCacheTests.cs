using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// The routed set cache with no Redis: a cache the key move names waits for the library, any other is served at once, and every call reaches the path it holds.
public sealed class RoutedSetCacheTests : RouterTestBase
{
    private const string Key = "k";
    private static readonly string[] Items = ["a", "b"];

    private static readonly Dictionary<string, (string Plain, Func<ISetCache, CancellationToken, Task<object?>> Run)> Operations = new(StringComparer.Ordinal)
    {
        ["add one"] = ("AddAsync", async (c, t) => await c.AddAsync(Key, "a", null, t)),
        ["add many"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, null, t)),
        ["add for a while"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, TimeSpan.FromMinutes(1), null, t)),
        ["add until"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, DateTimeOffset.MaxValue, null, t)),
        ["pop one"] = ("PopAsync", async (c, t) => await c.PopAsync<string>(Key, null, t)),
        ["pop many"] = ("PopAsync", async (c, t) => await c.PopAsync<string>(Key, 2, null, t)),
        ["members"] = ("MembersAsync", async (c, t) => await c.MembersAsync<string>(Key, null, t)),
        ["contains item"] = ("ContainsItemAsync", async (c, t) => await c.ContainsItemAsync(Key, "a", t)),
        ["count"] = ("CountAsync", async (c, t) => await c.CountAsync<string>(Key, t)),
        ["remove item"] = ("RemoveItemAsync", async (c, t) => await c.RemoveItemAsync(Key, "a", t)),
        ["remove items"] = ("RemoveItemsAsync", async (c, t) => await c.RemoveItemsAsync<string>(Key, Items, t)),
        ["remove"] = ("RemoveAsync", async (c, t) => await c.RemoveAsync<string>(Key, t)),
        ["contains"] = ("ContainsAsync", async (c, t) => await c.ContainsAsync<string>(Key, t)),
    };

    public static TheoryData<string> Names() => [.. Operations.Keys];

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_no_key_move_names_serves_each_call_from_its_set_cache_at_once(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false);
        var (expected, run) = Operations[name];

        var answer = await run(routed, Ct);

        plain.Calls.Should().Equal(expected);
        answer.Should().BeEquivalentTo(await run(new RecordingSetCache(), Ct), "the routed cache returns the set cache's answer");
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_the_key_move_names_refuses_each_call_until_the_library_is_up(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: true);

        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'queue'*not ready*");

        plain.Calls.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_the_library_binds_with_no_key_move_serves_each_call_from_its_set_cache(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: true);
        routed.Prepare(Parts(new FakeMigrationCache())).Commit();
        var (expected, run) = Operations[name];

        await run(routed, Ct);

        routed.Library.Should().BeSameAs(plain, "without a key move plane there is no drain switch");
        plain.Calls.Should().Equal(expected);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_of_an_instance_move_group_refuses_each_call_until_the_library_attaches_and_after_a_start_that_failed(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false, instanceMove: true);

        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>();
        routed.Prepare(Parts(new FakeMigrationCache())).Dispose();
        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task The_builder_closes_a_set_cache_whose_group_has_an_instance_move()
    {
        var plain = new RecordingSetCache();
        var builder = new RouterBuilder().AddSet(Registration(plain));
        builder.InstanceMoveGroups.Add("g");
        await using var router = new Router(NewCore(), builder.Registrations);

        await FluentActions.Awaiting(async () => await router.GetSet("queue").CountAsync<string>(Key, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task An_attachment_takes_effect_only_once_committed()
    {
        var routed = new RoutedSetCache(NewCore(), Registration(new RecordingSetCache()), moves: true);
        routed.IsSubscribed.Should().BeFalse();

        routed.Prepare(Parts(new FakeMigrationCache())).Dispose();
        routed.IsSubscribed.Should().BeFalse();
        await FluentActions.Awaiting(async () => await routed.CountAsync<string>(Key, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        using (var attachment = routed.Prepare(Parts(new FakeMigrationCache())))
        {
            attachment.Commit();
        }

        routed.IsSubscribed.Should().BeTrue();
    }

    [Fact]
    public async Task A_set_cache_keeps_nothing_local_and_has_no_topic_retry_or_clear()
    {
        var plain = new RecordingSetCache();
        using var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false);

        routed.Name.Should().Be(plain.Name);
        routed.Topic.Should().BeNull();
        routed.PendingKeys().Should().BeEmpty();
        await routed.WhenPendingSettledAsync();
        await routed.StopRetriesAsync();
        await routed.FlushAsync();
        await routed.InvalidateAsync();
        routed.WarnRetriesInFlight();
        routed.ResetLocal();
        routed.EvictLocal(Key);
        await FluentActions.Awaiting(async () => await routed.ClearAsync(Ct)).Should().ThrowAsync<NotSupportedException>().WithMessage("*RemoveAsync*");
        plain.Calls.Should().BeEmpty();
    }

    private static RouterSetCacheRegistration Registration(ISetCache cache) => new()
    {
        Name = "queue",
        Group = "g",
        Cache = cache,
        RedisKey = key => "l:queue:" + key,
    };

    private RouterCore NewCore() => new(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
}
