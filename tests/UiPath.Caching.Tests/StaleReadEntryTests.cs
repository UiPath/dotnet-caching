namespace UiPath.Caching.Tests;

public class StaleReadEntryTests
{
    private static readonly ICacheEntry<string?> Miss = Completed(NullCache.Instance.GetCacheEntryAsync<string>(new CacheKey("miss"), null));
    private static readonly DateTimeOffset Expiration = DateTimeOffset.UnixEpoch;
    private static readonly TimeSpan WriterWindow = TimeSpan.FromSeconds(10);

    public static TheoryData<ICacheEntry> OtherEntries => new()
    {
        new CacheEntryFactory().Create("v", Expiration),
        Miss,
        CreateMiss(new ManualTimeProvider()),
        new ForeignEntry(),
    };

    [Fact]
    public void A_stale_read_entry_is_found_and_stale()
    {
        var kept = new CacheEntryFactory().Create<string?>(null, Expiration);
        ICacheEntry entry = new StaleReadEntry<string>(kept, Expiration);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
    }

    [Fact]
    public void It_reports_the_given_expiration_and_the_kept_value_and_metadata()
    {
        var metadata = new Dictionary<string, string?> { ["ETag"] = "v1" };
        var kept = new CacheEntryFactory().Create("v", Expiration + WriterWindow, metadata);
        var entry = new StaleReadEntry<string>(kept, Expiration);

        entry.Expiration.Should().Be(Expiration);
        entry.Value.Should().Be("v");
        ((ICacheEntry)entry).Value.Should().Be("v");
        entry.Metadata.Should().BeSameAs(metadata);
    }

    [Fact]
    public void NewEntry_answers_an_entry_that_is_not_stale()
    {
        var kept = new CacheEntryFactory().Create("v", Expiration);
        var entry = new StaleReadEntry<string>(kept, Expiration);
        var newExpiration = Expiration + WriterWindow;
        var metadata = new Dictionary<string, string?> { ["ETag"] = "v2" };

        var rebuilt = entry.NewEntry(newExpiration, metadata);

        rebuilt.IsStale.Should().BeFalse();
        rebuilt.Value.Should().Be("v");
        rebuilt.Expiration.Should().Be(newExpiration);
        rebuilt.Metadata.Should().BeSameAs(metadata);
    }

    [Theory]
    [MemberData(nameof(OtherEntries), DisableDiscoveryEnumeration = true)]
    public void An_entry_from_any_other_source_is_not_stale(ICacheEntry entry)
    {
        entry.IsStale.Should().BeFalse();
    }

    [Fact]
    public void Serves_refuses_a_copy_past_the_writers_bound()
    {
        var clock = new ManualTimeProvider();
        var miss = CreateMiss(clock);
        var policy = new CachePolicy { FailSafeMaxStaleAge = WriterWindow * 2 };

        StaleRead.Serves(miss, policy, clock).Should().BeTrue();
        clock.StepUtc(WriterWindow);

        StaleRead.Serves(miss, policy, clock).Should().BeFalse();
    }

    [Fact]
    public void Serves_refuses_a_copy_past_the_callers_max_stale_age()
    {
        var clock = new ManualTimeProvider();
        var miss = CreateMiss(clock);
        var policy = new CachePolicy { FailSafeMaxStaleAge = WriterWindow / 2 };

        StaleRead.Serves(miss, policy, clock).Should().BeTrue();
        clock.StepUtc(WriterWindow / 2);

        StaleRead.Serves(miss, policy, clock).Should().BeFalse();
    }

    [Theory]
    [InlineData(10, 20)]
    [InlineData(5, 5)]
    public void Serves_applies_both_bounds_on_the_monotonic_clock_too(int elapsedSeconds, int maxAgeSeconds)
    {
        var clock = new ManualTimeProvider();
        var miss = CreateMiss(clock);
        var policy = new CachePolicy { FailSafeMaxStaleAge = TimeSpan.FromSeconds(maxAgeSeconds) };
        clock.StepUtc(TimeSpan.FromHours(-1));
        clock.Advance(TimeSpan.FromSeconds(elapsedSeconds) - TimeSpan.FromTicks(1));

        StaleRead.Serves(miss, policy, clock).Should().BeTrue();
        clock.Advance(TimeSpan.FromTicks(1));

        StaleRead.Serves(miss, policy, clock).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(false, true, false)]
    [InlineData(true, false, false)]
    [InlineData(null, true, false)]
    [InlineData(true, null, false)]
    public void Wanted_needs_both_FailSafeEnabled_and_the_option(bool? enabled, bool? staleReads, bool expected)
    {
        var policy = new CachePolicy { FailSafeEnabled = enabled, FailSafeAllowStaleReads = staleReads };

        StaleRead.Wanted(policy).Should().Be(expected);
    }

    private static T Completed<T>(ValueTask<T> pending) => pending.IsCompletedSuccessfully ? pending.Result : pending.AsTask().GetAwaiter().GetResult();

    private static StaleMiss<string> CreateMiss(TimeProvider clock)
    {
        var observed = ObservedBounds.From(clock, clock.GetTimestamp(), TimeSpan.Zero, WriterWindow);
        var kept = CacheEntryFactory.CreateObserved<string?>("v", Expiration, observed);
        return new(kept, Miss, Expiration, Expiration + WriterWindow, observed);
    }

    private sealed class ForeignEntry : ICacheEntry
    {
        public DateTimeOffset Expiration => StaleReadEntryTests.Expiration;

        public IDictionary<string, string?>? Metadata => null;

        public object? Value => "v";

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new CacheEntryFactory().Create(Value, expiration ?? Expiration, metadata);
    }
}
