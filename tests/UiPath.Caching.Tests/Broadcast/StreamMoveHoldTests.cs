using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Redis;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StreamMoveHoldTests(RedisContainerFixture fixture)
{
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    [Theory]
    [InlineData(KeyMoveStates.Off, false)]
    [InlineData(KeyMoveStates.Preparing, true)]
    [InlineData(KeyMoveStates.Copied, true)]
    [InlineData(KeyMoveStates.Done, false)]
    public void A_move_lasts_from_its_start_until_it_is_closed(string state, bool lasts)
    {
        var record = new StateRecord(state, MoverPasses.Forward, 1, "id", true, 1, string.Empty, 1, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty);
        var hold = new StreamMoveHold();

        StreamMoveHold.Lasts(record).Should().Be(lasts);
        StreamMoveHold.Lasts(null).Should().BeFalse();
        hold.Update("g1", record, ["a"]);
        hold.Holds("a", "g").Should().Be(lasts);
        hold.HoldsStream("a").Should().Be(lasts);
        hold.Holds("b", "g").Should().BeFalse("only the streams of the move");
    }

    [Fact]
    public void A_group_holds_a_stream_unless_its_node_entry_left_or_went_stale()
    {
        var hold = new StreamMoveHold();
        hold.Update("g1", Moving(KeyMoveStates.Copied), ["s1"]);

        hold.Holds("s1", "urn:gone").Should().BeTrue("no node list is known yet");
        hold.UpdateDeparted(["urn:gone"]);
        hold.Holds("s1", "urn:live").Should().BeTrue();
        hold.Holds("s1", "urn:new").Should().BeTrue("a group with no entry stays held");
        hold.Holds("s1", "urn:gone").Should().BeFalse("its node left or went stale");
        hold.Holds("s2", "urn:gone").Should().BeFalse("only the streams of the move");
        hold.HoldsStream("s1").Should().BeTrue("the stream itself stays held");
        hold.UpdateDeparted(null);
        hold.Holds("s1", "urn:gone").Should().BeTrue();
    }

    [Fact]
    public void One_group_going_off_leaves_the_streams_of_a_group_that_still_moves()
    {
        var hold = new StreamMoveHold();
        hold.Update("g1", Moving(KeyMoveStates.Copying), ["s1"]);
        hold.Update("g2", Moving(KeyMoveStates.Copying), ["s2", "s3"]);

        hold.Update("g2", Moving(KeyMoveStates.Off), []);

        hold.HoldsStream("s1").Should().BeTrue("g1 still moves");
        hold.HoldsStream("s2").Should().BeFalse();
        hold.Update("g1", Moving(KeyMoveStates.Copied), ["s1", "s4"]);
        hold.HoldsStream("s4").Should().BeTrue("an update replaces the streams of its own group");
        hold.Update("g1", null, []);
        hold.HoldsStream("s1").Should().BeFalse();
    }

    [Fact]
    public async Task The_maintainer_keeps_a_stream_with_no_group_while_the_move_needs_it_and_deletes_it_after()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var streamOptions = new RedisStreamsTopicOptions { MaintainerEnabled = true };
        var old = Clock.GetUtcNow().Subtract(streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(5));
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value", $"{old.ToUnixTimeMilliseconds()}-0");
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            NullTelemetryProvider.Instance,
            Options.Create(streamOptions),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            Clock);
        maintainer.Initialize();
        var hold = new StreamMoveHold();
        maintainer.GroupHold = hold;
        hold.Update("g1", Moving(KeyMoveStates.Copied), [streamKey.ToString()]);

        try
        {
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);
            (await db.KeyExistsAsync(streamKey)).Should().BeTrue("the move still needs the stream");

            hold.Update("g1", Moving(KeyMoveStates.Done), []);
            await db.KeyDeleteAsync(maintainer.LockKey);
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);
            (await db.KeyExistsAsync(streamKey)).Should().BeFalse();
        }
        finally
        {
            await db.KeyDeleteAsync(maintainer.QuarantineKey(streamKey));
            await db.KeyDeleteAsync(streamKey);
            await db.KeyDeleteAsync(maintainer.LockKey);
        }
    }

    [Fact]
    public async Task The_maintainer_keeps_a_group_the_move_needs_and_reaps_it_after_the_move()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10] };
        var streamKey = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("topic");
        var streamOptions = new RedisStreamsTopicOptions { MaintainerEnabled = true };
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await db.StreamAddAsync(streamKey, "field", "value");
        await db.StreamCreateConsumerGroupAsync(streamKey, "eager", "0-0");
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            NullTelemetryProvider.Instance,
            Options.Create(streamOptions),
            Options.Create(new RedisCacheOptions { Enabled = true }),
            Options.Create(cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            Clock);
        maintainer.Initialize();
        var hold = new StreamMoveHold();
        maintainer.GroupHold = hold;
        var quarantineKey = maintainer.QuarantineKey(streamKey);

        try
        {
            var elapsed = Clock.GetUtcNow().Subtract(streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToString("O");
            await db.HashSetAsync(quarantineKey, [new("eager", elapsed)]);
            hold.Update("g1", Moving(KeyMoveStates.Copying), [streamKey.ToString()]);

            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);
            (await db.StreamGroupInfoAsync(streamKey)).Select(g => g.Name).Should().Equal("eager");

            hold.Update("g1", Moving(KeyMoveStates.Done), [streamKey.ToString()]);
            await db.HashSetAsync(quarantineKey, [new("eager", elapsed)]);
            await db.KeyDeleteAsync(maintainer.LockKey);
            await maintainer.CheckStreamsAsync(TestContext.Current.CancellationToken);
            (await db.StreamGroupInfoAsync(streamKey)).Should().BeEmpty();
        }
        finally
        {
            await db.KeyDeleteAsync(quarantineKey);
            await db.KeyDeleteAsync(streamKey);
            await db.KeyDeleteAsync(maintainer.LockKey);
        }
    }

    private static StateRecord Moving(string state) =>
        new(state, MoverPasses.Forward, 1, "id", true, 1, string.Empty, 1, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty);

    private RedisConnector NewConnector()
    {
        var options = Options.Create(new RedisConnectionOptions { ConnectionString = fixture.ConnectionString, EnableHangDetection = false });
        var optionsProvider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
        var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
        return new RedisConnector(NullTelemetryProvider.Instance, optionsProvider, factory, options);
    }
}
