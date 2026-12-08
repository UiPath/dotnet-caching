using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

// The Redis tier reads normally, then confirms a candidate expired copy
// on the master when it met an expired frame. Frames are written raw with an expiration on the fake clock; Redis keeps them
// for minutes of real time, so no TTL bounds the outcome.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StaleReadBranchTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Kept = TimeSpan.FromMinutes(5);
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly RecordingTelemetryProvider _telemetry = new();

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    // A fresh frame answers from the ordinary read alone: no confirm read.
    [Fact]
    public async Task A_fresh_frame_is_found_with_no_confirm_read()
    {
        var node = await _rig.NodeAsync();
        var (key, _) = await StoreRawAsync(node, "v", Now + Life);
        _rig.Log.Take();

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeTrue();
        entry.Value.Should().Be("v");
        _rig.Log.Take().Count(c => c.Command == "EXEC").Should().Be(1, "only an expired frame takes the confirm read");
    }

    // The confirm read turns an expired frame inside its window into a stale miss, under a windowed format and, with the write gate
    // closed, under a plain one.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_expired_frame_inside_its_window_comes_back_as_a_stale_miss(bool gateClosed)
    {
        var node = await _rig.NodeAsync();
        var logical = Now - TimeSpan.FromSeconds(1);
        var (key, _) = await StoreRawAsync(node, "v", logical);
        if (gateClosed)
        {
            _rig.WriteGate.Close();
        }

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeFalse("a stale miss is a miss");
        entry.Value.Should().BeNull();
        entry.Metadata.Should().BeNull("a stale miss has the plain miss's metadata");
        var miss = entry.Should().BeAssignableTo<IStaleMiss>().Subject;
        ((ICacheEntry<string?>)miss.Kept).Value.Should().Be("v");
        miss.LogicalExpiration.ToUnixTimeMilliseconds().Should().Be(logical.ToUnixTimeMilliseconds());
        miss.Until.ToUnixTimeMilliseconds().Should().Be((logical + FrameWriteRig.Window).ToUnixTimeMilliseconds());
    }

    [Fact]
    public async Task The_stale_copy_read_answers_a_miss_under_a_policy_that_allows_stale_reads()
    {
        var node = await _rig.NodeAsync();
        CacheKey key = $"br:{Guid.NewGuid():N}";
        (await node.Cache.SetAsync(key, "v", Life, Policy, Ct)).Should().BeTrue();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        var staleReads = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = FrameWriteRig.Window, DistributedExpiration = Life, FailSafeAllowStaleReads = true };

        var entry = await ((IStaleCopyTier)node.Redis).GetCacheEntryOrStaleAsync<string>(key, staleReads, Ct);

        entry.Found.Should().BeFalse("only the layered cache may turn the copy into a stale answer");
        entry.Should().BeAssignableTo<IStaleMiss>();
    }

    // A frame past its stale window yields a plain miss.
    [Fact]
    public async Task A_frame_past_its_window_reads_as_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (key, _) = await StoreRawAsync(node, "v", Now - FrameWriteRig.Window - TimeSpan.FromSeconds(1));

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("the window is over");
    }

    // A copy of a null value, on a cache that keeps no nulls, is no copy: the decode finds nothing to hand back.
    [Fact]
    public async Task A_copy_of_a_null_value_reads_as_a_plain_miss()
    {
        var node = await _rig.NodeAsync(o => o.CacheNullValues = false);
        var (key, id) = await StoreRawAsync(node, "v", Now - TimeSpan.FromSeconds(1));
        (await _rig.Db.StringSetAsync(_rig.Raw(id), EntryFrame.Write([], Now - TimeSpan.FromSeconds(1), FrameWriteRig.Window, null), Kept)).Should().BeTrue();

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("a null copy is not kept");
    }

    // The confirm read answers alone: a key written fresh between the two reads is found live.
    [Fact]
    public async Task A_key_written_fresh_before_the_confirm_read_is_found_live()
    {
        var node = await _rig.NodeAsync();
        var (key, id) = await StoreRawAsync(node, "v", Now - TimeSpan.FromSeconds(1));
        var fresh = Frame(node, "w", Now + Life);
        BeforeConfirmRead(() => _rig.Db.StringSet(_rig.Raw(id), fresh, Kept));

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeTrue("the confirm read met a fresh frame");
        entry.Value.Should().Be("w");
    }

    // A confirm read that fails is a plain miss, never an error for the caller.
    [Fact]
    public async Task A_confirm_read_that_fails_reads_as_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        var (key, _) = await StoreRawAsync(node, "v", Now - TimeSpan.FromSeconds(1));
        BeforeConfirmRead(() => throw new InvalidOperationException("down"));

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("the confirm read answered nothing");
    }

    // Only the adopting caller asks for the copy: a direct read of an expired frame sends no confirm read.
    [Fact]
    public async Task A_direct_read_of_an_expired_frame_sends_no_confirm_read()
    {
        var node = await _rig.NodeAsync();
        var (key, _) = await StoreRawAsync(node, "v", Now - TimeSpan.FromSeconds(1));
        _rig.Log.Take();

        var entry = await node.Redis.GetCacheEntryAsync<string>(key, Policy, Ct);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("a direct caller has no use for the copy");
        _rig.Log.Take().Count(c => c.Command == "EXEC").Should().Be(1, "the anchored read alone");
    }

    // The read and its confirm read are one call, reported once.
    [Fact]
    public async Task A_stale_read_with_a_confirm_read_is_reported_once()
    {
        var node = await _rig.NodeAsync(services: s => s.AddSingleton<ICachingTelemetryProvider>(_telemetry));
        var (key, _) = await StoreRawAsync(node, "v", Now - TimeSpan.FromSeconds(1));
        var before = Reads();

        (await StaleReadAsync(node, key)).Should().BeAssignableTo<IStaleMiss>();

        (Reads() - before).Should().Be(1);
    }

    // The report comes from what the two reads found. A custom factory's miss entry that says it was found is handed to the caller and is still a miss.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_confirm_read_that_finds_no_entry_is_reported_as_a_miss_whatever_the_factory_s_miss_entry_says(bool confirmFails)
    {
        var node = await _rig.NodeAsync(o => o.EntryFactory = new FoundMissEntryFactory(), services: s => s.AddSingleton<ICachingTelemetryProvider>(_telemetry));
        var age = confirmFails ? TimeSpan.FromSeconds(1) : FrameWriteRig.Window + TimeSpan.FromSeconds(1);
        var (key, _) = await StoreRawAsync(node, "v", Now - age);
        if (confirmFails)
        {
            BeforeConfirmRead(() => throw new InvalidOperationException("down"));
        }

        var (hits, misses) = (Count(".Hits."), Count(".Misses."));

        var entry = await StaleReadAsync(node, key);

        entry.Found.Should().BeTrue("the caller gets the factory's miss entry as it is");
        (Count(".Misses.") - misses).Should().Be(1, "neither read found an entry");
        (Count(".Hits.") - hits).Should().Be(0);
    }

    private static async Task<ICacheEntry<string?>> StaleReadAsync(FrameWriteRig.Node node, CacheKey key) =>
        await ((IStaleCopyTier)node.Redis).GetCacheEntryOrStaleAsync<string>(key, Policy, Ct);

    private static byte[] Frame(FrameWriteRig.Node node, string value, DateTimeOffset expiration) =>
        EntryFrame.Write(((IByteCodecCache)node.Redis).Encode(value, null), expiration, FrameWriteRig.Window, null);

    private int Reads() => _telemetry.Metrics.Count(m => m.Name.StartsWith("Caching.Stats.", StringComparison.Ordinal));

    private int Count(string outcome) => _telemetry.Metrics.Count(m => m.Name.StartsWith("Caching.Stats.", StringComparison.Ordinal) && m.Name.Contains(outcome, StringComparison.Ordinal));

    /// <summary>Runs <paramref name="action"/> once, as the confirm read (the second transaction) begins.</summary>
    private void BeforeConfirmRead(Action action)
    {
        var transactions = 0;
        _rig.OnCommand = command =>
        {
            if (command == "MULTI" && Interlocked.Increment(ref transactions) == 2)
            {
                action();
            }
        };
    }

    /// <summary>A windowed frame of <paramref name="value"/> with <paramref name="expiration"/> on the fake clock, kept by Redis for minutes.</summary>
    private async Task<(CacheKey Key, string Id)> StoreRawAsync(FrameWriteRig.Node node, string value, DateTimeOffset expiration)
    {
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"sr:{id}";
        (await node.Cache.SetAsync(key, "seed", Kept, null, Ct)).Should().BeTrue();
        (await _rig.Db.StringSetAsync(_rig.Raw(id), Frame(node, value, expiration), Kept)).Should().BeTrue();
        return (key, id);
    }
}
