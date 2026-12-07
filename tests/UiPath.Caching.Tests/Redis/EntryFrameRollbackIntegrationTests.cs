using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Once FailSafeDistributedEnabled is turned off in every policy, a windowed frame only drains. Redis counts a TTL on real time while the nodes count on one
// ManualTimeProvider, so time passes by moving that clock and cutting the key's TTL by the same amount.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryFrameRollbackIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Step = TimeSpan.FromMinutes(2);
    private static readonly CachePolicy WithOption = FrameWriteRig.Windowed(Window, Life);
    private static readonly CachePolicy WithoutOption = new() { DistributedExpiration = Life };
    private static readonly FieldInfo Providers = typeof(CacheFactory).GetField("_providers", BindingFlags.Instance | BindingFlags.NonPublic)!;

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly string _run = "rb" + Guid.NewGuid().ToString("N")[..10];

    public enum Command
    {
        Set,
        TryAdd,
        Fill,
        StampedWrite,
        RefreshToATime,
        RefreshToNever,
        Read,
    }

    public static TheoryData<Command> Commands => [.. Enum.GetValues<Command>()];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task Periodic_refreshes_after_step_1_do_not_keep_a_windowed_frame()
    {
        var (a, b, key, id) = await TwoNodesAsync();
        TimeSpan? life = await WriteAsync(a, key, WithOption);
        var provider = ProviderOf(a);

        for (var minutes = 2; minutes <= 20; minutes += 2)
        {
            life = await PassAsync(id, life, Step);
            var (before, _) = await _rig.ReadRawAsync(id);
            (await b.Cache.RefreshAsync<string>(key, _rig.Manual.GetUtcNow() + TimeSpan.FromMinutes(30), WithoutOption, Ct)).Should().BeFalse($"at {minutes} minutes");
            var (after, _) = await _rig.ReadRawAsync(id);
            after.Should().Equal(before, $"a refresh at {minutes} minutes changes nothing");
            if (minutes < 5)
            {
                (await b.Cache.GetAsync<string>(key, WithoutOption, Ct)).Should().Be("v", $"the frame is fresh at {minutes} minutes");
            }
        }

        (await WindowedCountAsync(provider)).Should().Be(0);
    }

    [Fact]
    public async Task Writes_from_a_node_that_kept_the_option_hold_a_windowed_frame_past_the_timed_wait()
    {
        var (a, b, key, id) = await TwoNodesAsync();
        TimeSpan? life = await WriteAsync(a, key, WithOption);
        var provider = ProviderOf(a);

        for (var minutes = 2; minutes <= 20; minutes += 2)
        {
            life = await PassAsync(id, life, Step);
            life = await WriteAsync(b, key, WithOption);
            (await b.Cache.RefreshAsync<string>(key, _rig.Manual.GetUtcNow() + TimeSpan.FromHours(1), WithOption, Ct)).Should().BeFalse();
            if (minutes is 6 or 20)
            {
                (await WindowedCountAsync(provider)).Should().Be(1, $"at {minutes} minutes");
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_refresh_to_never_during_the_wait_does_not_persist_a_windowed_frame(bool optionNode)
    {
        var (a, b, key, id) = await TwoNodesAsync();
        TimeSpan? life = await WriteAsync(a, key, WithOption);
        life = await PassAsync(id, life, Step);
        var (before, _) = await _rig.ReadRawAsync(id);

        var refreshed = await b.Cache.RefreshAsync<string>(key, DateTimeOffset.MaxValue, optionNode ? WithOption : WithoutOption, Ct);

        refreshed.Should().BeFalse();
        var (after, ttl) = await _rig.ReadRawAsync(id);
        after.Should().Equal(before);
        ttl.Should().NotBeNull("the key keeps its TTL");
        life = await PassAsync(id, life, TimeSpan.FromMinutes(4) + TimeSpan.FromSeconds(1));
        life.Should().BeLessThanOrEqualTo(TimeSpan.Zero);
        (await WindowedCountAsync(ProviderOf(a))).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Commands))]
    public async Task After_step_1_the_windowed_count_only_falls(Command command)
    {
        var (a, b, key, id) = await TwoNodesAsync();
        var life = await WriteAsync(a, key, WithOption);
        var provider = ProviderOf(a);
        var before = await WindowedCountAsync(provider);
        var now = _rig.Manual.GetUtcNow();

        switch (command)
        {
            case Command.Set:
                await b.Cache.SetAsync(key, "w", Life, WithoutOption, Ct);
                break;
            case Command.TryAdd:
                await b.Cache.TryAddAsync(key, "w", Life, WithoutOption, Ct);
                break;
            case Command.Fill:
                await b.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("w"), Life, WithoutOption, Ct);
                break;
            case Command.StampedWrite:
                await b.Cache.SetIfChangedAsync(key, "w", StringComparer.Ordinal, Life, WithoutOption, Ct);
                break;
            case Command.RefreshToATime:
                await b.Cache.RefreshAsync<string>(key, now + TimeSpan.FromHours(1), WithoutOption, Ct);
                break;
            case Command.RefreshToNever:
                await b.Cache.RefreshAsync<string>(key, DateTimeOffset.MaxValue, WithoutOption, Ct);
                break;
            default:
                await b.Cache.GetAsync<string>(key, WithoutOption, Ct);
                break;
        }

        (await WindowedCountAsync(provider)).Should().BeLessThanOrEqualTo(before, "no command raises the count");
        if (command is Command.RefreshToATime or Command.RefreshToNever or Command.Read or Command.TryAdd or Command.Fill)
        {
            (await WindowedCountAsync(provider)).Should().Be(1, "a command that leaves the frame alone leaves it as it was");
            await PassAsync(id, life, TimeSpan.FromMinutes(6));
            (await WindowedCountAsync(provider)).Should().Be(0, "no command touched the key, so it is zero after 6 minutes");
        }
        else
        {
            (await WindowedCountAsync(provider)).Should().Be(0, "a write under a policy without the option replaces the frame");
        }
    }

    [Fact]
    public async Task A_frame_persisted_from_outside_stays_in_the_count()
    {
        var (a, _, key, id) = await TwoNodesAsync();
        await WriteAsync(a, key, WithOption);

        (await _rig.Db.KeyPersistAsync(_rig.Raw(id))).Should().BeTrue();
        (await PassAsync(id, null, TimeSpan.FromMinutes(20))).Should().BeNull();
        (await WindowedCountAsync(ProviderOf(a))).Should().Be(1, "a frame with no TTL is out of reach: the documented limit");
    }

    [Fact]
    public async Task With_the_gate_closed_the_entry_read_sends_GET_and_PTTL_and_still_reads_a_deadline_frame()
    {
        var node = await _rig.NodeAsync(static o => o.FrameClock = FrameClock.Client);
        var id = $"{_run}:{Guid.NewGuid():N}";
        CacheKey key = id;
        (await node.Cache.SetAsync(key, "v", Life, null, Ct)).Should().BeTrue();
        var (bytes, _) = await _rig.ReadRawAsync(id);
        bytes![..3].Should().Equal(0x0E, 0x01, 0x10);
        _rig.WriteGate.Close();
        _rig.Log.Take();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be("v");
        entry.Expiration.Should().BeCloseTo(_rig.Manual.GetUtcNow() + Life, TimeSpan.FromSeconds(5));
        _rig.Log.Take().Select(c => c.Command).Should().Equal("GET", "PTTL");
    }

    private static RedisCacheProvider ProviderOf(FrameWriteRig.Node node) =>
        ((Dictionary<string, ICacheProvider>)Providers.GetValue(node.Factory)!).Values.OfType<RedisCacheProvider>().Single();

    private static async Task<TimeSpan> WriteAsync(FrameWriteRig.Node node, CacheKey key, CachePolicy policy)
    {
        (await node.Cache.SetAsync(key, "v", Life, policy, Ct)).Should().BeTrue();
        return policy.FailSafeDistributedEnabled == true ? Life + Window : Life;
    }

    /// <summary>Moves the clock of every node by <paramref name="by"/> and cuts the key's TTL by as much; a key whose life ran out is gone. Answers the life left, or null for a key with none.</summary>

    private async Task<(FrameWriteRig.Node A, FrameWriteRig.Node B, CacheKey Key, string Id)> TwoNodesAsync()
    {
        var a = await _rig.NodeAsync(static o => o.AwaitRefresh = true);
        var b = await _rig.NodeAsync(static o => o.AwaitRefresh = true);
        var id = $"{_run}:{Guid.NewGuid():N}";
        return (a, b, id, id);
    }

    private async Task<TimeSpan?> PassAsync(string id, TimeSpan? life, TimeSpan by)
    {
        _rig.Manual.Advance(by);
        if (life is not { } left)
        {
            return null;
        }

        if (left <= TimeSpan.Zero)
        {
            return left;
        }

        left -= by;
        var raw = _rig.Raw(id);
        if (left <= TimeSpan.Zero)
        {
            await _rig.Db.KeyDeleteAsync(raw);
        }
        else
        {
            await _rig.Db.KeyExpireAsync(raw, left);
        }

        return left;
    }

    private async Task<long> WindowedCountAsync(RedisCacheProvider provider)
    {
        var report = await provider.CountFormatsByReasonAsync(new CacheKey($"{_run}:*"), Ct);
        return report.ByReason.GetValueOrDefault(FormatInventory.FormatReason(FormatInventory.FrameWindowedName));
    }


}
