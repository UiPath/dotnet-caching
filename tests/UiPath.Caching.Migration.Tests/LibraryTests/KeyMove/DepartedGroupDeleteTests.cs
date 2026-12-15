using System.Globalization;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Redis;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class DepartedGroupDeleteTests(RedisContainerFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";

    // Fresh is 30 s, gone is 100 s, so the idle horizon is 100 s. Redis ages idle times and entries on its own clock,
    // so the windows are long enough that the real time a loaded run takes cannot cross one.
    private static readonly FormatNegotiationOptions Negotiation = new() { AdvertiseInterval = TimeSpan.FromSeconds(10), LivenessWindow = TimeSpan.FromSeconds(10) };
    private static readonly TimeSpan Quarantine = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan TrimInterval = TimeSpan.FromHours(1);

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly CacheOptions _cacheOptions = new() { Enabled = true, KeyNamespace = $"rp{Guid.NewGuid():N}"[..10] };
    private readonly RecordingTelemetryProvider _telemetry = new();
    private RedisConnector? _connector;
    private RedisKey _stream;
    private string? _aclUser;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static RedisCacheOptions RedisOptions => new() { Enabled = true, FormatNegotiation = Negotiation };

    private IDatabase Db => _connector!.Database;

    private RedisKey NodeListKey => NodeListStore.KeyFor(_cacheOptions, RedisOptions);

    public async ValueTask InitializeAsync()
    {
        if (!fixture.Enabled)
        {
            return;
        }

        _connector = await ConnectAsync(fixture.ConnectionString);
        _stream = new PrefixStrategy(RedisKeyspaces.Streams, _cacheOptions).GetRedisKey("topic");
        await Db.StreamAddAsync(_stream, "field", "value");
    }

    public async ValueTask DisposeAsync()
    {
        if (_connector is not null)
        {
            await Db.KeyDeleteAsync(_stream);
            await Db.KeyDeleteAsync(NodeListKey);
            if (_aclUser is not null)
            {
                await RedisTestKeys.OnPrimariesAsync(Db.Multiplexer, "ACL", "DELUSER", _aclUser);
            }

            _connector.Dispose();
        }
    }

    [Theory]
    [InlineData(false, "stale")]
    [InlineData(true, "left")]
    public async Task A_departed_nodes_caught_up_group_on_a_quiet_stream_is_quarantined_then_deleted(bool left, string reason)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        if (left)
        {
            await AdvertiseAsync(owner, left: true);
        }
        else
        {
            await AdvertiseAsync(owner, ageMs: 500_000);
        }

        await PassAsync();
        (await GroupsAsync()).Should().Contain(owner, "the first pass only quarantines");
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");

        await PassAsync();

        (await GroupsAsync()).Should().NotContain(owner);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name == Metrics.DepartedGroupDeleted).Which.Properties!["Reason"].Should().Be(reason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Before_Redis_7_2_a_departed_nodes_group_is_kept_and_not_even_quarantined(bool left)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion < new Version(7, 2), "Before Redis 7.2 a consumer's idle time ignores read attempts.");
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        if (left)
        {
            await AdvertiseAsync(owner, left: true);
        }
        else
        {
            await AdvertiseAsync(owner, ageMs: 500_000);
        }

        var maintainer = await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");
        await PassAsync();

        (await GroupsAsync()).Should().Contain(owner, "an idle time that ignores read attempts cannot protect a live owner that restarted");
        (await Db.HashGetAsync(maintainer.QuarantineKey(_stream), owner)).HasValue.Should().BeFalse("a group that is never judged is never quarantined");
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Fact]
    public async Task The_node_list_snapshot_is_not_held_after_a_pass()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, left: true);

        var maintainer = await PassAsync();

        (await Db.HashGetAsync(maintainer.QuarantineKey(_stream), owner)).HasValue.Should().BeTrue("the pass read the node list and judged the group");
        maintainer.HoldsDepartedSnapshot.Should().BeFalse();
    }

    [Fact]
    public async Task Entries_below_the_trim_cutoff_are_trimmed_by_min_id_and_the_rest_are_kept()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(6, 2), "XTRIM MINID needs Redis 6.2.");
        const string owner = "urn:live-node";
        await StreamAtAsync("1000-0", "2499-5", "2500-0", "4000-0");
        await JoinAsync(owner);
        await AdvertiseAsync(owner);
        // The cutoff is the clock less the trim interval: 2500 ms after the epoch, between the second entry and the third.
        _clock.Advance(TrimInterval + TimeSpan.FromMilliseconds(2500));

        await PassAsync();

        (await EntryIdsAsync()).Should().Equal(["2500-0", "4000-0"], "XTRIM MINID removes the entries below the cutoff and keeps the one at it");
        (await GroupsAsync()).Should().Contain(owner);
    }

    [Fact]
    public async Task A_held_stream_is_not_trimmed()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(6, 2), "XTRIM MINID needs Redis 6.2.");
        const string owner = "urn:live-node";
        await StreamAtAsync("1000-0", "2499-5", "2500-0", "4000-0");
        await JoinAsync(owner);
        await AdvertiseAsync(owner);
        _clock.Advance(TrimInterval + TimeSpan.FromMilliseconds(2500));
        var maintainer = Maintainer(_connector!);
        var hold = new StreamMoveHold();
        hold.Update("g1", MovingState(), [_stream.ToString()]);
        maintainer.GroupHold = hold;

        await SweepAsync(maintainer);

        (await EntryIdsAsync()).Should().Equal("1000-0", "2499-5", "2500-0", "4000-0");
    }

    [Fact]
    public async Task A_held_stream_keeps_the_group_of_a_live_node_and_deletes_the_group_of_a_departed_one()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string gone = "urn:gone-node";
        const string alive = "urn:alive";
        await JoinAsync(gone);
        await JoinAsync(alive);
        await AdvertiseAsync(alive);
        await AdvertiseAsync(gone, left: true);
        var hold = new StreamMoveHold();
        hold.Update("g1", MovingState(), [_stream.ToString()]);
        var maintainer = Maintainer(_connector!);
        maintainer.GroupHold = hold;

        await SweepAsync(maintainer);
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync(alive);
        await SweepAsync(maintainer);

        (await GroupsAsync()).Should().Contain(alive).And.NotContain(gone);
    }

    [Fact]
    public async Task A_trim_by_min_id_the_server_refuses_leaves_the_entries_and_is_not_sent_again()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(6, 2), "XTRIM MINID needs Redis 6.2.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        const string owner = "urn:live-node";
        await StreamAtAsync("1000-0", "4000-0");
        await JoinAsync(owner);
        await AdvertiseAsync(owner);
        _clock.Advance(TrimInterval + TimeSpan.FromMilliseconds(2500));
        var user = $"it-noxtrim-{Guid.NewGuid():N}"[..20];
        await RedisTestKeys.OnPrimariesAsync(Db.Multiplexer, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-xtrim");
        _aclUser = user;
        using var denied = await ConnectAsync($"{fixture.ConnectionString},user={user},password=pw");
        var trims = 0;
        var counted = new InterceptingConnector(denied, before: (method, _) =>
        {
            if (method.Name == nameof(IDatabase.StreamTrimByMinIdAsync))
            {
                Interlocked.Increment(ref trims);
            }

            return (false, null);
        });
        var maintainer = Maintainer(counted);

        await SweepAsync(maintainer);
        await SweepAsync(maintainer);

        Volatile.Read(ref trims).Should().Be(1, "the refusal turns trimming by minimum id off for the maintainer");
        (await EntryIdsAsync()).Should().Equal(["1000-0", "4000-0"], "the refused trim removed nothing");
        (await GroupsAsync()).Should().Contain(owner, "the pass goes on past the refusal");
    }

    [Fact]
    public async Task A_fresh_nodes_group_is_kept()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        const string owner = "urn:live-node";
        await JoinAsync(owner);

        for (var pass = 0; pass < 3; pass++)
        {
            await AdvertiseAsync(owner);
            await PassAsync();
            await AdvanceAsync(Quarantine);
        }

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Theory]
    [InlineData("urn:absent-node")]
    [InlineData("urn:host-p123-abcd1234?stack=uipath.caching.migration")]
    public async Task An_absent_owner_whose_consumers_stayed_idle_is_deleted_in_a_fleet_that_advertises(string owner)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Idle time counts read attempts from Redis 7.2.");
        await JoinAsync(owner);
        await AdvanceAsync(TimeSpan.FromSeconds(130));

        await AdvertiseAsync("urn:alive");
        await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");
        await PassAsync();

        (await GroupsAsync()).Should().NotContain(owner);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name == Metrics.DepartedGroupDeleted).Which.Properties!["Reason"].Should().Be("absent_idle");
    }

    [Fact]
    public async Task An_absent_owner_whose_consumer_keeps_polling_past_the_horizon_and_the_quarantine_is_kept()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        const string owner = "urn:silent-but-alive";
        await JoinAsync(owner);
        for (var pass = 0; pass < 18; pass++)
        {
            await Db.StreamReadGroupAsync(_stream, owner, owner, ">", 1);
            await AdvertiseAsync("urn:alive");
            await PassAsync();
            await AdvanceAsync(TimeSpan.FromSeconds(10));
        }

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Fact]
    public async Task An_owner_that_reads_again_before_the_delete_keeps_its_group()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:back-again";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, ageMs: 500_000);
        await PassAsync();
        await AdvanceAsync(Quarantine * 2);

        // Its entry is still stale, but it reads the stream again: the delete script sees a consumer idle for less than the quarantine.
        await Db.StreamReadGroupAsync(_stream, owner, owner, ">", 1);
        await AdvertiseAsync("urn:alive");
        await PassAsync();

        (await GroupsAsync()).Should().Contain(owner);
    }

    [Fact]
    public async Task An_absent_owner_is_kept_when_no_node_advertises()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        const string owner = "urn:unknown-node";
        await JoinAsync(owner);
        await AdvanceAsync(TimeSpan.FromSeconds(130));

        await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await PassAsync();

        (await GroupsAsync()).Should().Contain(owner, "with nobody advertising, an absent owner cannot be judged");
    }

    [Fact]
    public async Task Nothing_is_deleted_while_the_node_list_cannot_be_read()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvanceAsync(TimeSpan.FromSeconds(130));
        await Db.StringSetAsync(NodeListKey, "not a hash");

        await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await PassAsync();

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_owner_that_advertises_fresh_between_the_two_reads_keeps_its_group(bool left)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:back-between-reads";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, left: left, ageMs: left ? 0 : 500_000);
        await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");

        // The owner returns right after the pass's first read of the node list, before the re-check that precedes the delete.
        var reads = 0;
        await PassAsync(before: null, after: (method, _, result) =>
        {
            if (method.Name == nameof(IDatabaseAsync.ScriptEvaluateAsync) && ++reads == 1)
            {
                AdvertiseAsync(owner).GetAwaiter().GetResult();
            }

            return result;
        });

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Fact]
    public async Task A_group_is_kept_when_the_maintainer_lock_no_longer_holds_its_value()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, left: true);
        await PassAsync();
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");

        await PassAsync(before: (method, _) => method.Name == nameof(IDatabaseAsync.LockQueryAsync) ? (true, Task.FromResult(new RedisValue("another-maintainer"))) : (false, null));

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    [Fact]
    public async Task An_absent_owner_whose_consumer_just_read_is_not_even_quarantined()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Idle time counts read attempts from Redis 7.2.");
        const string owner = "urn:silent-but-alive";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");

        var maintainer = await PassAsync();

        (await Db.HashGetAsync(maintainer.QuarantineKey(_stream), owner)).HasValue.Should().BeFalse("an idle consumer is the only evidence that an absent owner left");
    }

    [Fact]
    public async Task Without_scripts_a_left_owners_group_is_deleted_by_the_two_command_fallback()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:gone-node";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, left: true);
        await PassAsync(before: RefuseScripts);
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");

        await PassAsync(before: RefuseScripts);

        (await GroupsAsync()).Should().NotContain(owner);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name == Metrics.DepartedGroupDeleted).Which.Properties!["Reason"].Should().Be("left");
    }

    [Fact]
    public async Task Without_scripts_a_left_owner_that_reads_again_keeps_its_group()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:back-again";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, left: true);
        await PassAsync(before: RefuseScripts);
        await AdvanceAsync(Quarantine * 2);
        await Db.StreamReadGroupAsync(_stream, owner, owner, ">", 1);
        await AdvertiseAsync("urn:alive");

        await PassAsync(before: RefuseScripts);

        (await GroupsAsync()).Should().Contain(owner);
    }

    [Fact]
    public async Task Without_scripts_a_stale_entry_is_not_trusted_because_its_age_may_come_from_another_clock()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        Assert.SkipUnless(fixture.ServerVersion >= new Version(7, 2), "Departed groups are judged from Redis 7.2.");
        const string owner = "urn:old-entry";
        await JoinAsync(owner);
        await AdvertiseAsync("urn:alive");
        await AdvertiseAsync(owner, ageMs: 500_000);
        await PassAsync(before: RefuseScripts);
        await AdvanceAsync(Quarantine * 2);
        await AdvertiseAsync("urn:alive");

        await PassAsync(before: RefuseScripts);

        (await GroupsAsync()).Should().Contain(owner);
        _telemetry.Metrics.Should().NotContain(m => m.Name == Metrics.DepartedGroupDeleted);
    }

    private static StateRecord MovingState() =>
        new(KeyMoveStates.Copied, MoverPasses.Forward, 1, "id", true, 1, string.Empty, 1, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty, string.Empty);

    private static (bool Handled, object? Result) RefuseScripts(System.Reflection.MethodInfo method, object?[] args) =>
        method.Name == nameof(IDatabaseAsync.ScriptEvaluateAsync)
            ? (true, Task.FromException<RedisResult>(new RedisCommandException("scripts are disabled")))
            : (false, null);

    private static async Task<RedisConnector> ConnectAsync(string connectionString)
    {
        var options = Options.Create(new RedisConnectionOptions { ConnectionString = connectionString, EnableHangDetection = false });
        var connector = new RedisConnector(NullTelemetryProvider.Instance, new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options), new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance), options);
        await connector.ConnectAsync(Ct);
        return connector;
    }

    private async Task AdvanceAsync(TimeSpan elapsed)
    {
        _clock.Advance(elapsed);
        await RedisConsumerClock.AdvanceAsync(Db, _stream, elapsed);
    }

    private async Task JoinAsync(string node)
    {
        await Db.StreamCreateConsumerGroupAsync(_stream, node, "$");

        // Before Redis 7.0 a read that delivers nothing makes no consumer, and a group without one is deleted as empty, so the consumer is made first.
        await Db.ExecuteAsync("XGROUP", "CREATECONSUMER", _stream, node, node);
        await Db.StreamReadGroupAsync(_stream, node, node, ">", 1);
    }

    private async Task AdvertiseAsync(string node, bool left = false, long ageMs = 0)
    {
        var text = new NodeAdvertisement("test", node, [NodeAdvertisement.Json], new Dictionary<string, IReadOnlyList<string>>(), Left: left).Encode();
        var time = (RedisResult[])(await Db.ExecuteAsync("TIME"))!;
        var now = (long.Parse((string)time[0]!, CultureInfo.InvariantCulture) * 1000) + (long.Parse((string)time[1]!, CultureInfo.InvariantCulture) / 1000);
        await Db.HashSetAsync(NodeListKey, node, string.Create(CultureInfo.InvariantCulture, $"{now - ageMs}|{text}"));
    }

    private async Task<RedisStreamHealthMaintainer> PassAsync(
        Func<System.Reflection.MethodInfo, object?[], (bool Handled, object? Result)>? before = null,
        Func<System.Reflection.MethodInfo, object?[], object?, object?>? after = null)
    {
        IRedisConnector connector = before is null && after is null ? _connector! : new InterceptingConnector(_connector!, before, after);
        var maintainer = Maintainer(connector);
        await SweepAsync(maintainer);
        return maintainer;
    }

    private RedisStreamHealthMaintainer Maintainer(IRedisConnector connector)
    {
        var maintainer = new RedisStreamHealthMaintainer(
            connector,
            _telemetry,
            Options.Create(new RedisStreamsTopicOptions { MaintainerEnabled = true, MaintainerQuarantineInterval = Quarantine, MaintainerCheckInterval = TimeSpan.FromMinutes(1), MaintainerTrimInterval = TrimInterval }),
            Options.Create(RedisOptions),
            Options.Create(_cacheOptions),
            NullLogger<RedisStreamHealthMaintainer>.Instance,
            _clock);
        maintainer.Initialize();
        return maintainer;
    }

    private async Task SweepAsync(RedisStreamHealthMaintainer maintainer)
    {
        // The lock of the last pass would still be held for its interval.
        await Db.KeyDeleteAsync(maintainer.LockKey);
        await maintainer.CheckStreamsAsync(Ct);
    }

    // The stream again with entries at the given ids, which place them on either side of a trim cutoff.
    private async Task StreamAtAsync(params string[] ids)
    {
        await Db.KeyDeleteAsync(_stream);
        foreach (var id in ids)
        {
            await Db.StreamAddAsync(_stream, "field", "value", id);
        }
    }

    private async Task<string[]> EntryIdsAsync() =>
        [.. (await Db.StreamRangeAsync(_stream)).Select(e => e.Id.ToString())];

    private async Task<string[]> GroupsAsync() =>
        [.. (await Db.StreamGroupInfoAsync(_stream)).Select(g => g.Name!)];
}
