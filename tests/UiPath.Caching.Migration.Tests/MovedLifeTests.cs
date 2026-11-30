using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// L1 to L5: the life a moved value may have, from the key's TTL and the frame of the value.
public sealed class MovedLifeTests
{
    private static readonly DateTimeOffset At = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public static TheoryData<string, long, long?, int?, bool, long> Cases => new()
    {
        // case, key TTL (ms), frame expiration after At (ms; null: never), window (s; null: no window), expired, TTL (ms)
        { "L1 plain with a TTL", 5_000, null, null, false, 5_000 },
        { "L1 plain without a TTL", -1, null, null, false, -1 },
        { "L2 never on a key without a TTL", -1, null, 60, true, 0 },
        { "L3 never on a key with a TTL", 70_000, null, 60, false, 10_000 },
        { "L3 at 1 ms", 60_001, null, 60, false, 1 },
        { "L3 below 1 ms", 60_000, null, 60, true, 0 },
        { "L4 finite on a key without a TTL", -1, 30_000, 60, true, 0 },
        { "L5 the frame ends first", 3_660_000, 60_000, 3_600, false, 60_000 },
        { "L5 the key ends first", 70_000, 3_600_000, 60, false, 10_000 },
        { "L5 at 1 ms", 3_660_000, 1, 3_600, false, 1 },
        { "L5 below 1 ms", 3_660_000, 0, 3_600, true, 0 },
        { "L5 past", 3_660_000, -5_000, 3_600, true, 0 },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public void Each_case_gives_its_life(string name, long keyTtlMs, long? expiresAfterMs, int? windowSeconds, bool expired, long ttlMs)
    {
        var decoded = Decoded<Item>.Of(new Item(name)) with
        {
            ExpiresAt = windowSeconds is null ? null : expiresAfterMs is { } after ? At.AddMilliseconds(after) : DateTimeOffset.MaxValue,
            StaleWindow = windowSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
        };

        var life = MovedLife.Of(keyTtlMs, At, decoded);

        life.Expired.Should().Be(expired);
        if (!expired)
        {
            life.TtlMs.Should().Be(ttlMs);
        }
    }

    [Fact]
    public void A_frame_without_a_window_keeps_the_key_ttl()
    {
        var decoded = Decoded<Item>.Of(new Item("v")) with { ExpiresAt = null, StaleWindow = null };

        MovedLife.Of(-1, At, decoded).Should().Be(new MovedLife(false, -1));
        MovedLife.Of(42, At, decoded).Should().Be(new MovedLife(false, 42));
    }

    [Fact]
    public void A_fractional_millisecond_of_frame_life_is_dropped()
    {
        var decoded = Decoded<Item>.Of(new Item("v")) with { ExpiresAt = At.AddTicks(16_000), StaleWindow = TimeSpan.FromHours(1) };

        MovedLife.Of(3_660_000, At, decoded).Should().Be(new MovedLife(false, 1), "1.6 ms floors to 1 ms and never rounds up to 2");
    }
}
