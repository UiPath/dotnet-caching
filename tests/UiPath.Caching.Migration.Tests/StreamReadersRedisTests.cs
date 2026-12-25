using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StreamReadersRedisTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";

    private readonly string _run = $"streamreaders-test:{Guid.NewGuid():N}";
    private ConnectionMultiplexer? _redis;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _redis!.GetDatabase();

    private string Pattern => _run + ":stream:*";

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_redis is not null)
        {
            var server = _redis.GetServer(_redis.GetEndPoints()[0]);
            foreach (var key in server.Keys(Db.Database, _run + "*"))
            {
                await Db.KeyDeleteAsync(key);
            }

            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task The_scan_lists_the_streams_the_pattern_names_and_no_other_key()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old");
        await StreamWithReaderAsync("b", "urn:old");
        await Db.StringSetAsync(_run + ":stream:text", "not a stream");
        await StreamWithReaderAsync("elsewhere", "urn:old", prefix: _run + ":other:");

        var keys = await new StreamKeyScan(_ => ValueTask.FromResult(Db), Pattern, _ => ValueTask.FromResult(string.Empty)).ScanAsync(Ct);

        keys.Select(key => key.Key.ToString()).Should().BeEquivalentTo(_run + ":stream:a", _run + ":stream:b");
    }

    [Fact]
    public async Task The_keys_come_back_as_stored_and_are_read_without_the_connections_key_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        var prefixed = Db.WithKeyPrefix(prefix);
        await prefixed.StreamAddAsync("stream:a", "f", "v");
        await prefixed.StreamCreateConsumerGroupAsync("stream:a", "urn:old", StreamPosition.Beginning);
        await prefixed.StreamReadGroupAsync("stream:a", "urn:old", "c1", ">", 1);
        var unprefixed = StreamKeyScan.Unprefixed(prefixed);

        var scan = new StreamKeyScan(_ => ValueTask.FromResult(unprefixed), prefix + "stream:*", _ => ValueTask.FromResult(prefix));
        var keys = await scan.ScanAsync(Ct);

        keys.Select(key => key.Key.ToString()).Should().Equal(prefix + "stream:a");
        var groups = await Groups(unprefixed).GroupsAsync(keys[0].Key, Ct);
        groups.Should().Equal("urn:old");
    }

    [Fact]
    public async Task A_stream_key_that_is_not_text_is_read_by_the_bytes_it_is_stored_with()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        RedisKey stored = (byte[])[.. Encoding.UTF8.GetBytes(_run + ":stream:"), 0xC3, 0x28];
        await Db.StreamAddAsync(stored, "f", "v");
        await Db.StreamCreateConsumerGroupAsync(stored, "urn:old-build", StreamPosition.Beginning);
        await Db.StreamReadGroupAsync(stored, "urn:old-build", "c1", ">", 1);

        var view = await Readers()!.ReadAsync(Ct);

        view.Groups.Should().Equal(["urn:old-build"], "a key read as text names a stream that does not exist, whose groups are nobody's");
    }

    [Fact]
    public async Task A_given_pattern_on_a_prefixing_connector_finds_the_readers_of_a_stream_outside_the_connectors_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        await StreamWithReaderAsync("a", "urn:inside", prefix + "stream:");
        await StreamWithReaderAsync("b", "urn:outside", _run + ":shared:stream:");
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = _run }).Build().GetSection("Caching");
        var root = Root(_run + ":*stream:*", _run, streams: true, new PrefixingConnector(_redis!, prefix));

        // No source connection: the scan and the group reads go over the application's connector, whose database prefixes every key.
        var setup = AdvertisementSetup.TryCreate(root, new RouterBuilder().UseCutoverWhen(_ => true), "p1", section, NullLogger.Instance);

        var readers = setup!.StreamReaders.Should().BeOfType<StreamReaders>().Subject;
        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:inside", "urn:outside");
    }

    [Fact]
    public async Task A_topic_with_a_stream_key_strategy_of_its_own_has_its_stream_listed_with_those_the_pattern_names()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old-build", StreamPrefix());
        await StreamWithReaderAsync("orders", "urn:custom", _run + ":custom:");
        await StreamWithReaderAsync("unused", "urn:other", _run + ":custom:");
        var topics = Topics();
        topics.Configure("Orders", options => options.RedisStreamKeyStrategy = new CustomKeys(_run + ":custom:"));
        topics.Configure("audit", options => options.PollBatchSize = 10);
        topics.Configure("missing", options => options.RedisStreamKeyStrategy = new CustomKeys(_run + ":custom:"));

        var view = await Readers(null, _run, topics: topics)!.ReadAsync(Ct);

        view.Groups.Should().Equal("urn:custom", "urn:old-build");
        view.SinceOwnRead.Keys.Should().Equal(["urn:old-build"], "a key strategy of one topic may name the streams of other applications, and the streams under the application's KeyNamespace stay its own");
    }

    [Fact]
    public async Task A_topic_that_goes_back_to_the_default_key_strategy_reads_a_stream_of_the_applications_own()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("orders", "urn:custom", _run + ":custom:");
        await StreamWithReaderAsync("audit", "urn:old-build", StreamPrefix());
        var topics = Topics();
        topics.Configure("audit", options => options.RedisStreamKeyStrategy = null);

        var readers = Readers(null, _run, topics: topics, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = new CustomKeys(_run + ":custom:")));
        var view = await readers!.ReadAsync(Ct);

        view.Groups.Should().Equal("urn:custom", "urn:old-build");
        view.SinceOwnRead.Keys.Should().Equal(["urn:old-build"], "the default strategy keeps the topic's stream under the application's KeyNamespace");
    }

    [Fact]
    public async Task A_topics_own_stream_is_listed_with_a_given_pattern_under_the_connectors_prefix_and_with_no_pattern_at_all()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        await StreamWithReaderAsync("a", "urn:old-build");
        await StreamWithReaderAsync("orders", "urn:custom", prefix + "custom:");
        var topics = Topics();
        topics.Configure("orders", options => options.RedisStreamKeyStrategy = new CustomKeys("custom:"));
        var connector = new PrefixingConnector(_redis!, prefix);

        (await Readers(Pattern, null, connector: connector, topics: topics)!.ReadAsync(Ct)).Groups.Should().Equal("urn:custom", "urn:old-build");
        (await Readers(null, null, connector: connector, topics: topics)!.ReadAsync(Ct)).Groups.Should().Equal("urn:custom");
    }

    [Fact]
    public async Task The_live_groups_are_those_a_consumer_read_recently_less_the_routers_stack_groups_and_the_ignore_list()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old-build");
        await StreamWithReaderAsync("a", "urn:ignored");
        await StreamWithReaderAsync("a", "urn:host-p1?stack=uipath.caching.migration");
        await StreamWithReaderAsync("a", "urn:old-host?stack=reports");
        await Db.StreamCreateConsumerGroupAsync(_run + ":stream:a", "urn:never-read", StreamPosition.Beginning);

        var readers = Readers(("Cutover:IgnoredStreamReaders:0", "urn:ignored"));

        readers.Should().NotBeNull();
        var view = await readers!.ReadAsync(Ct);
        view.Groups.Should().Equal("urn:old-build", "urn:old-host?stack=reports");
        view.SinceOwnRead.Should().BeEmpty("a pattern that is given may name the streams of other applications");
    }

    [Fact]
    public void The_check_is_off_with_IgnoreStreamReaders_and_with_neither_a_maintainer_pattern_nor_a_key_namespace()
    {
        Readers(("Cutover:IgnoreStreamReaders", "true")).Should().BeNull();
        Readers(pattern: null).Should().BeNull();
        Readers(pattern: " ").Should().BeNull();
    }

    [Fact]
    public void The_check_is_off_for_an_application_that_registers_no_redis_streams_transport()
    {
        Readers(Pattern, _run, streams: false).Should().BeNull("its stream options are always there, but it has no stream for an older node to read");
        Readers(null, _run, streams: false).Should().BeNull();
        Readers(null, _run).Should().NotBeNull();
        Readers(null, _run, services: services => services.Configure<CacheOptions>(options => options.BroadcastEnabled = false)).Should().BeNull("with broadcast off the topic factory hands out no provider, so the transport is never used");
        Readers(null, _run, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.Enabled = false)).Should().BeNull("the topic factory never hands out a provider that is not enabled");
    }

    [Fact]
    public void A_malformed_IgnoreStreamReaders_attests_nothing_and_keeps_the_check() =>
        Readers(("Cutover:IgnoreStreamReaders", "yes")).Should().NotBeNull();

    [Fact]
    public async Task With_no_maintainer_pattern_the_scan_uses_the_maintainers_default_under_the_application_key_namespace()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old-build", StreamPrefix());

        var readers = Readers(pattern: null, keyNamespace: _run);

        readers.Should().NotBeNull();
        var view = await readers!.ReadAsync(Ct);
        view.Groups.Should().Equal("urn:old-build");
        view.SinceOwnRead.Keys.Should().Equal(["urn:old-build"], "the application's KeyNamespace names its own streams only");
    }

    [Fact]
    public async Task An_application_that_names_no_key_namespace_is_still_checked_by_its_stream_key_strategy_or_under_the_routers_key_namespace()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:custom", _run + ":custom:");
        await StreamWithReaderAsync("a", "urn:old-build", StreamPrefix());

        var byStrategy = Readers(null, null, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = new CustomKeys(_run + ":custom:")));
        var bySection = Readers(null, null, settings: ("KeyNamespace", _run));

        byStrategy.Should().NotBeNull("a stream key strategy of its own needs no KeyNamespace");
        (await byStrategy!.ReadAsync(Ct)).Groups.Should().Equal("urn:custom");
        bySection.Should().NotBeNull("the router's library stack takes the section's KeyNamespace, so its streams carry it");
        var view = await bySection!.ReadAsync(Ct);
        view.Groups.Should().Equal("urn:old-build");
        view.SinceOwnRead.Keys.Should().Equal("urn:old-build");
    }

    [Fact]
    public async Task A_connector_whose_prefix_cannot_be_asked_fails_the_listing_and_is_not_scanned_under_the_configured_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old-build", _run + ":svc:" + StreamPrefix());

        // A decorated database: its type tells no prefix, and the probe that would ask the server fails.
        var decorated = Substitute.For<IDatabase>();
        decorated.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).ThrowsAsync(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"));
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(decorated);
        var readers = Readers(null, _run, connector: connector);

        var listing = () => readers!.ReadAsync(Ct);

        await listing.Should().ThrowAsync<InvalidOperationException>("a scan under no prefix finds no stream, and the gate would open on it").WithMessage("*did not answer the key prefix probe*");
    }

    [Fact]
    public async Task A_group_costs_a_lookup_only_with_a_consumer_and_a_stream_one_more_only_for_a_group_idle_past_the_window_before_7_2()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var stream = _run + ":stream:a";
        await StreamWithReaderAsync("a", "urn:one");
        await StreamWithReaderAsync("a", "urn:two");
        await Db.StreamCreateConsumerGroupAsync(stream, "urn:never-read", StreamPosition.Beginning);
        var counted = CallCountingDatabase.Over(Db, out var calls);
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var within = new CutoverStreamGroups(_ => ValueTask.FromResult(counted), new UndeliveredWait(clock, TimeSpan.FromSeconds(120)), TimeSpan.FromSeconds(120)) { CountsAttempts = _ => false };

        foreach (var group in await within.GroupsAsync(stream, Ct))
        {
            await within.IdleAsync(stream, group, Ct);
        }

        calls.Of(nameof(IDatabase.StreamConsumerInfoAsync)).Should().Be(2, "a group with no consumer has no reader to look up");
        calls.Of(nameof(IDatabase.StreamInfoAsync)).Should().Be(0, "no group is idle past the window");

        // A window no idle time fits in: both groups are past it, and the stream's last entry is read once for the two.
        var past = new CutoverStreamGroups(_ => ValueTask.FromResult(counted), new UndeliveredWait(clock, TimeSpan.FromSeconds(120)), TimeSpan.FromTicks(-1)) { CountsAttempts = _ => false };
        foreach (var group in await past.GroupsAsync(stream, Ct))
        {
            (await past.IdleAsync(stream, group, Ct)).Should().Be(group == "urn:never-read" ? (TimeSpan?)null : TimeSpan.Zero);
        }

        calls.Of(nameof(IDatabase.StreamInfoAsync)).Should().Be(1);
    }

    [Fact]
    public async Task With_a_source_connection_the_derived_pattern_takes_the_prefix_the_applications_connector_really_prepends()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        await StreamWithReaderAsync("a", "urn:old-build", prefix + StreamPrefix());

        // KeyPrefix is not set, while the connector's database prepends one.
        var readers = Readers(null, _run, connector: new PrefixingConnector(_redis!, prefix));

        (await readers!.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
    }

    [Fact]
    public async Task On_the_librarys_connection_the_setup_scans_under_the_connectors_prefix_and_reads_the_groups_through_it()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        await StreamWithReaderAsync("a", "urn:old-build", prefix + StreamPrefix());
        await StreamWithReaderAsync("b", "urn:unprefixed", StreamPrefix());
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = _run }).Build().GetSection("Caching");
        var root = Root(null, _run, streams: true, new PrefixingConnector(_redis!, prefix));

        // No source connection: the node entry, the scan and the group reads all go over the application's connector.
        var setup = AdvertisementSetup.TryCreate(root, new RouterBuilder().UseCutoverWhen(_ => true), "p1", section, NullLogger.Instance);

        var readers = setup!.StreamReaders.Should().BeOfType<StreamReaders>().Subject;
        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
    }

    [Fact]
    public async Task With_a_named_destination_the_streams_of_the_application_are_scanned_over_the_application_connector_and_its_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc:";
        await StreamWithReaderAsync("a", "urn:old-build", prefix + StreamPrefix());
        await StreamWithReaderAsync("b", "urn:on-destination", _run + ":dst:" + StreamPrefix());
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = _run }).Build().GetSection("Caching");
        var destination = new PrefixingConnector(_redis!, _run + ":dst:");
        var root = Root(null, _run, streams: true, new PrefixingConnector(_redis!, prefix));
        var builder = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g1", Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), RedisKey = key => key })
            .UseCutoverWhen(_ => true);
        builder.UseInstanceMove(
            new InstanceMoveOptions { Source = new PrefixingConnector(_redis!, _run + ":src:"), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = ["g1"], ClockRegressionBound = TimeSpan.Zero, Destination = destination },
            moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1"));

        var setup = AdvertisementSetup.TryCreate(root, builder, "p1", section, NullLogger.Instance);

        // The application's caches stay on its connector, so its older nodes read their streams there, not on the destination.
        var readers = setup!.StreamReaders.Should().BeOfType<StreamReaders>().Subject;
        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
    }

    [Fact]
    public void Without_a_cutover_setting_the_setup_makes_no_stream_reader_check()
    {
        var section = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = _run }).Build().GetSection("Caching");
        var root = Root(null, _run, streams: true, connector: null);

        var setup = AdvertisementSetup.TryCreate(root, new RouterBuilder().UseSourceConnection(() => throw new RedisException("not used")), "p1", section, NullLogger.Instance);

        setup!.StreamReaders.Should().BeNull();
    }

    [Fact(Timeout = 60000)]
    public async Task On_a_server_that_counts_only_deliveries_a_group_that_is_idle_past_the_window_still_counts_while_it_has_nothing_left_to_read()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var stream = _run + ":stream:quiet";
        await StreamWithReaderAsync("quiet", "urn:old-build");

        // The server counts idle time in whole milliseconds, so right after the read it can still be zero.
        while ((await Db.StreamConsumerInfoAsync(stream, "urn:old-build")).Single().IdleTimeInMilliseconds == 0)
        {
            TestContext.Current.CancellationToken.ThrowIfCancellationRequested();
        }

        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);

        // A window no idle time fits in, so the group is past it without a wait.
        var window = TimeSpan.FromTicks(-1);
        var deliveries = new CutoverStreamGroups(_ => ValueTask.FromResult(Db), new UndeliveredWait(clock, TimeSpan.FromSeconds(120)), window) { CountsAttempts = _ => false };
        var attempts = new CutoverStreamGroups(_ => ValueTask.FromResult(Db), new UndeliveredWait(clock, TimeSpan.FromSeconds(120)), window) { CountsAttempts = _ => true };

        (await deliveries.GroupsAsync(stream, Ct)).Should().Equal("urn:old-build");
        (await deliveries.IdleAsync(stream, "urn:old-build", Ct)).Should().Be(TimeSpan.Zero, "before Redis 7.2 a node that polls a quiet stream is never seen to read");
        await attempts.GroupsAsync(stream, Ct);
        (await attempts.IdleAsync(stream, "urn:old-build", Ct)).Should().NotBe(TimeSpan.Zero, "from 7.2 the idle time counts every read attempt, so it is taken as it is");

        // An entry the group is not given: it counts until the entry has waited for the window.
        await Db.StreamAddAsync(stream, "f", "v2");
        await deliveries.GroupsAsync(stream, Ct);
        (await deliveries.IdleAsync(stream, "urn:old-build", Ct)).Should().Be(TimeSpan.Zero);
        clock.Advance(TimeSpan.FromSeconds(120));
        await deliveries.GroupsAsync(stream, Ct);
        (await deliveries.IdleAsync(stream, "urn:old-build", Ct)).Should().NotBe(TimeSpan.Zero, "a node that reads would have been given the entry");
    }

    [Fact]
    public async Task On_a_server_that_counts_only_deliveries_a_group_of_a_stream_whose_entries_were_all_trimmed_has_nothing_left_to_read()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var stream = _run + ":stream:trimmed";
        await StreamWithReaderAsync("trimmed", "urn:old-build");

        // An entry that is trimmed before the group is given it: the stream's last generated id stays past the group's last delivery.
        await Db.StreamAddAsync(stream, "f", "v2");
        (await Db.StreamTrimAsync(stream, 0)).Should().Be(2);
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var deliveries = new CutoverStreamGroups(_ => ValueTask.FromResult(Db), new UndeliveredWait(clock, TimeSpan.FromSeconds(120)), TimeSpan.FromTicks(-1)) { CountsAttempts = _ => false };

        await deliveries.GroupsAsync(stream, Ct);
        (await deliveries.IdleAsync(stream, "urn:old-build", Ct)).Should().Be(TimeSpan.Zero);
        clock.Advance(TimeSpan.FromSeconds(120));
        await deliveries.GroupsAsync(stream, Ct);

        (await deliveries.IdleAsync(stream, "urn:old-build", Ct)).Should().Be(TimeSpan.Zero, "a stream that holds no entry gives a live reader nothing, however long it waits");
    }

    [Fact]
    public async Task The_derived_pattern_matches_a_key_namespace_with_glob_characters_as_it_is_written()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var keyNamespace = _run + @"[1]*?\x";
        await StreamWithReaderAsync("a", "urn:old-build", StreamPrefix(keyNamespace));

        // A key the namespace would match when read as a pattern.
        await StreamWithReaderAsync("a", "urn:other", StreamPrefix(_run + @"1zz\x"));

        var readers = Readers(pattern: null, keyNamespace: keyNamespace);

        (await readers!.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
    }

    [Fact]
    public async Task The_derived_pattern_matches_a_key_strategy_with_glob_characters_on_either_side_of_the_stream_name_as_it_is_written()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("orders:events[2]", "urn:old-build", _run + ":tenant[1]*:");

        // Keys the strategy's key would match when read as a pattern.
        await StreamWithReaderAsync("orders:events2", "urn:other", _run + ":tenant1:");
        await StreamWithReaderAsync("orders:events[2]", "urn:another", _run + ":tenant[1]zz:");

        var readers = Readers(null, null, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = new CustomKeys(_run + ":tenant[1]*:", ":events[2]")));

        (await readers!.ReadAsync(Ct)).Groups.Should().Equal(["urn:old-build"], "a key that does not end in the stream name still names the application's streams");
    }

    [Fact]
    public async Task The_derived_pattern_keeps_the_bytes_of_a_key_strategy_whose_keys_are_not_text()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        byte[] prefix = [.. Encoding.UTF8.GetBytes(_run + ":"), 0xC3, 0x28, (byte)':'];
        RedisKey stored = (byte[])[.. prefix, .. "orders"u8];
        await Db.StreamAddAsync(stored, "f", "v");
        await Db.StreamCreateConsumerGroupAsync(stored, "urn:old-build", StreamPosition.Beginning);
        await Db.StreamReadGroupAsync(stored, "urn:old-build", "c1", ">", 1);

        var readers = Readers(null, null, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = new BinaryKeys(prefix)));

        (await readers!.ReadAsync(Ct)).Groups.Should().Equal(["urn:old-build"], "a pattern read as text names keys that do not exist, whose groups are nobody's");
    }

    [Fact]
    public async Task A_key_strategy_that_does_not_put_the_stream_name_in_the_key_as_it_is_written_fails_the_listing()
    {
        var readers = Readers(null, null, services: services => services.Configure<RedisStreamsTopicOptions>(options => options.RedisStreamKeyStrategy = new HashedKeys()));

        var listing = () => readers!.ReadAsync(Ct);

        await listing.Should().ThrowAsync<InvalidOperationException>("a scan for the key of one name finds no stream, and the gate would open on it").WithMessage("*MaintainerSearchPattern*");
    }

    [Fact]
    public async Task The_derived_pattern_matches_a_connector_prefix_with_glob_characters_as_it_is_written()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var prefix = _run + ":svc[1]*:";
        await StreamWithReaderAsync("a", "urn:old-build", prefix + StreamPrefix());
        await StreamWithReaderAsync("a", "urn:other", _run + ":svc1zz:" + StreamPrefix());

        var readers = Readers(null, _run, connector: new PrefixingConnector(_redis!, prefix));

        (await readers!.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
    }

    [Fact]
    public async Task A_connector_prefix_that_is_not_text_fails_the_listing_since_no_pattern_names_the_keys_under_it()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var readers = Readers(null, _run, connector: new PrefixingConnector(_redis!, new byte[] { 0xC3, 0x28 }));

        var listing = () => readers!.ReadAsync(Ct);

        await listing.Should().ThrowAsync<InvalidOperationException>().WithMessage("*not UTF-8*");
    }

    [Fact]
    public async Task A_stream_or_a_group_that_is_gone_reads_as_no_group_and_no_consumer()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await StreamWithReaderAsync("a", "urn:old-build");
        var groups = Groups(Db);

        (await groups.GroupsAsync(_run + ":stream:none", Ct)).Should().BeEmpty();
        (await groups.IdleAsync(_run + ":stream:a", "urn:none", Ct)).Should().BeNull();
        (await groups.IdleAsync(_run + ":stream:none", "urn:none", Ct)).Should().BeNull();
    }

    private static CutoverStreamGroups Groups(IDatabase database) =>
        new(_ => ValueTask.FromResult(database), new UndeliveredWait(new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.FromSeconds(120)), TimeSpan.FromSeconds(120));

    private static PerTopicOptionsRegistry<RedisStreamsTopicOptions> Topics() =>
        new(new ConfigurationBuilder().Build().GetSection("Topics"));

    private static ServiceProvider Root(string? pattern, string? keyNamespace, bool streams, IRedisConnector? connector, PerTopicOptionsRegistry<RedisStreamsTopicOptions>? topics = null, Action<IServiceCollection>? configure = null)
    {
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .Configure<RedisStreamsTopicOptions>(options => options.MaintainerSearchPattern = pattern)
            .Configure<CacheOptions>(options => options.KeyNamespace = keyNamespace!);
        if (streams)
        {
            // Only the registration is asked: the check must not build the application's transport.
            services.AddSingleton<RedisStreamsTopicProvider>(_ => throw new InvalidOperationException("The stream reader check built the application's Streams provider."));
        }

        if (connector is not null)
        {
            services.AddSingleton(connector);
        }

        if (topics is not null)
        {
            services.AddSingleton(topics);
        }

        configure?.Invoke(services);
        return services.BuildServiceProvider();
    }

    // The prefix of the maintainer's default pattern for the run's KeyNamespace.
    private string StreamPrefix(string? keyNamespace = null) =>
        new UiPath.Caching.Broadcast.Redis.PrefixStrategy(UiPath.Caching.Redis.RedisKeyspaces.Streams, new CacheOptions { KeyNamespace = keyNamespace ?? _run }).GetRedisKey("x").ToString()[..^1];

    private StreamReaders? Readers(params (string Key, string Value)[] settings) => Readers(Pattern, settings);

    private StreamReaders? Readers(string? pattern, params (string Key, string Value)[] settings) => Readers(pattern, null, settings: settings);

    private StreamReaders? Readers(string? pattern, string? keyNamespace, bool streams = true, IRedisConnector? connector = null, PerTopicOptionsRegistry<RedisStreamsTopicOptions>? topics = null, Action<IServiceCollection>? services = null, params (string Key, string Value)[] settings)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(settings.ToDictionary(setting => "Caching:" + setting.Key, setting => (string?)setting.Value))
            .Build();
        return AdvertisementSetup.StreamReadersOf(Root(pattern, keyNamespace, streams, connector, topics, services), configuration.GetSection("Caching"), _ => ValueTask.FromResult(Db), new FormatNegotiationOptions(), string.Empty, NullLogger.Instance);
    }

    private async Task StreamWithReaderAsync(string stream, string group, string? prefix = null)
    {
        var key = (prefix ?? _run + ":stream:") + stream;
        await Db.StreamAddAsync(key, "f", "v");
        await Db.StreamCreateConsumerGroupAsync(key, group, StreamPosition.Beginning);
        await Db.StreamReadGroupAsync(key, group, "c1", ">", 1);
    }

    private sealed class CustomKeys(string prefix, string suffix = "") : IRedisStreamKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(TopicKey topicKey) => prefix + topicKey.Name + suffix;
    }

    private sealed class BinaryKeys(byte[] prefix) : IRedisStreamKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(TopicKey topicKey) => (byte[])[.. prefix, .. Encoding.UTF8.GetBytes(topicKey.Name)];
    }

    private sealed class HashedKeys : IRedisStreamKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(TopicKey topicKey) => "hashed:" + Convert.ToHexString(Encoding.UTF8.GetBytes(topicKey.Name));
    }
}
