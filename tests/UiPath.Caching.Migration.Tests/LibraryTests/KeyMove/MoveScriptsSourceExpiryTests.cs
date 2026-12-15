using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// These tests change the server-wide keyspace notification setting.
[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public class MoveScriptsSourceExpiryTests(RedisContainerFixture fixture)
{
    private const string NotificationsSetting = "notify-keyspace-events";
    private const string ExpireEvent = "expire";
    private const string PersistEvent = "persist";

    private const string PlainWrite = """
        local function write_move(key, payload, px)
            redis.call('DEL', key)
            redis.call('HSET', key, 'body', payload)
        end
        """;

    private const string ExpiringWrite = """
        local function write_move(key, payload, px)
            redis.call('DEL', key)
            redis.call('HSET', key, 'body', payload)
            if px > 0 then redis.call('PEXPIRE', key, px) end
        end
        """;

    private const string NoMatch = """
        local function matches_move(key, expected)
            return false
        end
        """;

    [Theory]
    [InlineData(false, 30_000L, 1)]
    [InlineData(true, 30_000L, 1)]
    [InlineData(false, -1L, 0)]
    [InlineData(true, -1L, 0)]
    public async Task A_source_write_sends_one_expiry_command_unless_the_adapter_write_already_set_it(bool writeSetsExpiry, long px, int expiryCommands)
    {
        await using var env = await MoveTestEnvironment.CreateAsync(fixture, useScripts: true);
        await using var observer = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var server = observer.GetServer(observer.GetEndPoints()[0]);
        var previous = (await server.ConfigGetAsync(NotificationsSetting)).Single().Value;
        var layout = new MoveScripts.SourceLayout(writeSetsExpiry ? ExpiringWrite : PlainWrite, NoMatch, writeSetsExpiry);
        var src = env.Make("src");
        var marker = env.Make("marker");
        var channelPrefix = $"__keyspace@{env.Db.Database}__:";
        var srcChannel = RedisChannel.Literal($"{channelPrefix}{src}");
        var markerChannel = RedisChannel.Literal($"{channelPrefix}{marker}");
        await env.Db.HashSetAsync(src, "body", "old");
        await env.Db.KeyExpireAsync(src, TimeSpan.FromMinutes(10));

        try
        {
            await server.ConfigSetAsync(NotificationsSetting, previous + "KA");
            var notifications = await observer.GetSubscriber().SubscribeAsync(RedisChannel.Pattern(channelPrefix + env.KeyPrefix + "*"));

            (await env.Scripts.SourceSetAsync(src, env.Ctl, MoveTestEnvironment.Id, "new", px, onlyIfAbsent: false, layout)).Should().Be(1);
            await env.Db.HashSetAsync(marker, "done", "1");

            // Redis sends the marker's event after every event of the write on the same subscription.
            var events = new List<string>();
            while ((await notifications.ReadAsync(TestContext.Current.CancellationToken)) is var message && message.Channel != markerChannel)
            {
                if (message.Channel == srcChannel)
                {
                    events.Add(message.Message.ToString());
                }
            }

            events.Count(e => e is ExpireEvent or PersistEvent).Should().Be(expiryCommands);
        }
        finally
        {
            await server.ConfigSetAsync(NotificationsSetting, previous);
        }

        (await env.Db.HashGetAsync(src, "body")).Should().Be("new");
        var life = await env.Db.KeyTimeToLiveAsync(src);
        if (px == -1)
        {
            life.Should().BeNull();
        }
        else
        {
            life!.Value.Should().BeGreaterThan(TimeSpan.FromSeconds(28)).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(30));
        }
    }
}
