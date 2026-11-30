using UiPath.Caching.Redis;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;

namespace UiPath.Caching.Tests.Redis;

// The layered node runs on a clock of its own, so it keeps no copy of a windowed frame. Its clock ticks once a
// second: the Redis tier's bound of a frame with 100 days of life is out of its range, and must not be read.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class AdoptionClockOrderIntegrationTests(RedisContainerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_frame_with_validators_from_another_clock_is_served_without_a_local_copy()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off);
        var node = h.Build(h.Redis, clock: new SecondsClock(h.Time));
        var (key, raw) = await h.KeyAsync();
        var life = TimeSpan.FromDays(100);
        var bytes = EntryFrame.Write(((IByteCodecCache)h.Redis).Encode("A", null), h.Time.GetUtcNow() + life, FrameHarness.Window, EntryValidators.From("tag", null));
        (await h.Db.StringSetAsync(raw, bytes)).Should().BeTrue();
        (await h.Db.KeyExpireAsync(raw, life + FrameHarness.Window)).Should().BeTrue();

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
        (await node.Cache.GetCacheEntryAsync<string>(key, null, Ct)).Metadata.Should().Contain(EntryValidators.ETagKey, "tag");
        node.Holds(key).Should().BeFalse();
        await h.Db.KeyDeleteAsync(raw);
    }

    private sealed class SecondsClock(ManualTimeProvider inner) : TimeProvider
    {
        public override long TimestampFrequency => 1;

        public override long GetTimestamp() => inner.GetTimestamp() / TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            inner.CreateTimer(callback, state, dueTime, period);
    }
}
