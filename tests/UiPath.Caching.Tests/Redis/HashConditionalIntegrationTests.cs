using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Broadcast;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class HashConditionalIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly RedisTestSignals _signals = new();
    private readonly string _app = $"hc{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_merge_whose_guard_holds_writes_the_fields_keeps_the_others_and_the_lifetime()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        var ttl = TimeSpan.FromMinutes(10);
        (await cache.SetAsync<string>(key, Fields(("D", "json"), ("T", "100"), ("F", "1")), ttl, Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().Be(ConditionalWriteResult.Applied);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("D", "json"), ("T", "100"), ("F", "0")));
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeCloseTo(ttl, TimeSpan.FromSeconds(30), "the merge does not touch the lifetime");
    }

    [Fact]
    public async Task A_merge_whose_guard_differs_writes_nothing()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "101"), ("F", "1")), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0"), ("X", "x")), null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "101"), ("F", "1")));
    }

    [Fact]
    public async Task A_merge_into_a_missing_key_is_false_and_creates_no_key()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_merge_whose_guard_field_is_missing_is_false()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("F", "1")), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "100", Fields(("F", "0")), null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("F", "1")));
    }

    [Fact]
    public async Task A_merge_with_an_expiration_gives_the_hash_that_lifetime()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1")), TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("T", "2")), TimeSpan.FromMinutes(2), null, Ct)).Should().Be(ConditionalWriteResult.Applied);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "2")));
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeCloseTo(TimeSpan.FromMinutes(2), TimeSpan.FromSeconds(30));
    }

    // The deadline reaches the server as the instant it names, so the server's clock decides whether it has passed, not a span counted before the command was sent.
    [Fact]
    public async Task A_merge_with_a_deadline_the_server_has_passed_ends_the_hash_though_the_clock_of_the_cache_has_not_reached_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();
        _time.StepUtc(TimeSpan.FromHours(-1));
        var deadline = _time.GetUtcNow().AddMinutes(1);

        var applied = await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), deadline, null, Ct);

        applied.Should().Be(ConditionalWriteResult.Applied);
        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse("the server had passed the deadline when the script ran");
    }

    // The time left is read before the first write: a user who may write but may not read the clock gets a script that fails with nothing changed, not a hash with new fields and its old life.
    [Fact]
    public async Task A_merge_with_a_deadline_changes_nothing_when_the_server_refuses_the_clock()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        var user = $"notime{Guid.NewGuid():N}"[..20];
        await using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        try
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-time");
            var cache = Hashes("a", fieldBatch: 100, connectionString: $"{fixture.ConnectionString},user={user},password=pw");
            var key = (CacheKey)$"it-{Guid.NewGuid():N}";
            (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), TimeSpan.FromMinutes(30), Ct)).Should().BeTrue();

            ConditionalWriteResult merge;
            try
            {
                merge = await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), _time.GetUtcNow().AddMinutes(10), null, Ct);
            }
            catch (RedisException)
            {
                merge = ConditionalWriteResult.Unknown;
            }

            merge.Should().NotBe(ConditionalWriteResult.Applied, "the script could not run");
            (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "1")), "nothing was written before the script failed");
            (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(25));
        }
        finally
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "DELUSER", user);
        }
    }

    // The server turns the deadline into the time left, so the user needs no command beyond the expiry commands a write has always used.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_merge_with_a_deadline_needs_no_command_beyond_the_ones_a_cache_user_already_had(bool passed)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        var user = $"nopexpireat{Guid.NewGuid():N}"[..20];
        await using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        try
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-pexpireat");
            var cache = Hashes("a", fieldBatch: 100, connectionString: $"{fixture.ConnectionString},user={user},password=pw");
            var key = (CacheKey)$"it-{Guid.NewGuid():N}";
            (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), TimeSpan.FromMinutes(30), Ct)).Should().BeTrue();
            if (passed)
            {
                _time.StepUtc(TimeSpan.FromHours(-1));
            }

            var deadline = _time.GetUtcNow().AddMinutes(passed ? 1 : 10);

            (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), deadline, null, Ct)).Should().Be(ConditionalWriteResult.Applied);

            if (passed)
            {
                (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse("the server had passed the deadline");
            }
            else
            {
                (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "0")));
                (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeCloseTo(TimeSpan.FromMinutes(10), TimeSpan.FromSeconds(30));
            }
        }
        finally
        {
            await RedisTestKeys.OnPrimariesAsync(admin, "ACL", "DELUSER", user);
        }
    }

    [Fact]
    public async Task A_remove_whose_guard_holds_deletes_the_hash_and_one_that_differs_keeps_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "100"), ("F", "1")), Ct)).Should().BeTrue();

        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "99", null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        (await cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "F", "1", null, Ct)).Should().Be(ConditionalWriteResult.Applied, "the guard may be any field");

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "100", null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet, "the key is gone");
    }

    [Fact]
    public async Task A_remove_with_a_missing_guard_field_keeps_the_hash()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("F", "1")), Ct)).Should().BeTrue();

        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "100", null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        (await cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_set_of_the_guard_field_between_the_read_and_the_conditional_write_is_not_lost()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "100"), ("F", "1")), Ct)).Should().BeTrue();

        // The flush job read T=100; a newer write lands before it writes.
        var seen = (await cache.GetAsync<string>(key, ["T"], Ct))["T"];
        (await cache.SetAsync<string>(key, Fields(("T", "200"), ("F", "1")), new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", seen, Fields(("F", "0")), null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", seen, null, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "200"), ("F", "1")), "the newer write stands and still needs its flush");
    }

    [Fact]
    public async Task Concurrent_compare_and_sets_of_one_field_never_lose_an_update()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("N", "0")), Ct)).Should().BeTrue();
        const int Workers = 8;
        const int Steps = 25;

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(_ => Task.Run(
            async () =>
            {
                for (var done = 0; done < Steps;)
                {
                    var current = (await cache.GetAsync<string>(key, ["N"], Ct))["N"]!;
                    var next = (int.Parse(current, System.Globalization.CultureInfo.InvariantCulture) + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
                    if (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "N", current, Fields(("N", next)), null, Ct) == ConditionalWriteResult.Applied)
                    {
                        done++;
                    }
                }
            },
            Ct)));

        (await cache.GetAsync<string>(key, ["N"], Ct))["N"].Should().Be((Workers * Steps).ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task A_merge_that_asks_for_no_expiry_takes_the_expiry_off_while_one_that_names_none_keeps_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "2")), null, Ct)).Should().Be(ConditionalWriteResult.Applied);
        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().NotBeNull("a merge that names no expiry keeps the one the hash has");

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "3")), DateTimeOffset.MaxValue, null, Ct)).Should().Be(ConditionalWriteResult.Applied);

        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeNull("an expiry of MaxValue is no expiry");
        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "3")));
    }

    [Fact]
    public async Task A_merge_with_the_longest_time_to_live_takes_the_expiry_off_instead_of_setting_a_finite_one()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), TimeSpan.FromMinutes(10), Ct)).Should().BeTrue();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "2")), TimeSpan.MaxValue, null, Ct)).Should().Be(ConditionalWriteResult.Applied);

        (await cache.TimeToLiveAsync<string>(key, Ct)).Should().BeNull("TimeSpan.MaxValue is no expiry, as for every other write");
        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "2")));
    }

    [Fact]
    public async Task A_token_that_is_cancelled_before_the_command_is_sent_answers_unavailable_and_changes_nothing()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await cache.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), Ct)).Should().BeTrue();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        (await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "2")), null, cancelled.Token)).Should().Be(ConditionalWriteResult.Unavailable);
        (await cache.RemoveIfFieldEqualsAsync<string>(key, "T", "1", null, cancelled.Token)).Should().Be(ConditionalWriteResult.Unavailable);

        (await cache.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "1")));
    }

    [Fact]
    public async Task A_nonpositive_lifetime_throws_whatever_the_state_of_the_hash()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Hashes("a", fieldBatch: 100);
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";

        var act = async () => await cache.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), TimeSpan.Zero, null, Ct);

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task A_hash_cache_with_a_local_memory_tier_refuses_the_conditional_writes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var layered = Hashes("a");
        var key = (CacheKey)$"it-{Guid.NewGuid():N}";
        (await layered.SetAsync<string>(key, Fields(("T", "1"), ("F", "1")), Ct)).Should().BeTrue();

        var merge = async () => await layered.SetFieldsIfFieldEqualsAsync<string>(key, "T", "1", Fields(("F", "0")), null, Ct);
        var removal = async () => await layered.RemoveIfFieldEqualsAsync<string>(key, "T", "1", null, Ct);

        await merge.Should().ThrowAsync<NotSupportedException>();
        await removal.Should().ThrowAsync<NotSupportedException>();
        (await layered.GetAsync<string>(key, Ct)).Should().BeEquivalentTo(Fields(("T", "1"), ("F", "1")));
    }
    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static Dictionary<string, string?> Fields(params (string Name, string? Value)[] pairs) => pairs.ToDictionary(p => p.Name, p => p.Value);

    private IHashCache Hashes(string source, int fieldBatch = 1000, string? connectionString = null)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString ?? fixture.ConnectionString);
                    b.AddRedis(o => o.HashFieldBatchSize = fieldBatch);
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                })
            .ObserveRedisSignals(_signals)
            .SubscribeBroadcastAtOnce()
            .BuildServiceProvider();
        _nodes.Add(provider);
        StreamsReady.Await(provider);
        provider.Listen();
        return provider.GetRequiredService<ICacheFactory>().CreateHashCache(fieldBatch == 1000 ? KnownCacheProviderNames.InMemoryRedis : KnownCacheProviderNames.Redis);
    }
}
