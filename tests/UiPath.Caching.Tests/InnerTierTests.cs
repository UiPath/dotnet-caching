namespace UiPath.Caching.Tests;

public sealed class InnerTierTests
{
    [Fact]
    public void No_tier_is_not_shared_and_reports_no_capability()
    {
        var sut = InnerTier.None;

        sut.Should().BeOfType<NoInnerTier>();
        sut.IsShared.Should().BeFalse();
        sut.Shared.Should().BeNull();
        sut.Versioned.Should().BeNull();
        sut.Connection.Should().BeNull();
    }

    [Fact]
    public void The_null_caches_are_no_tier()
    {
        InnerTier.For(NullCache.Instance).Should().BeSameAs(InnerTier.None);
        InnerTier.For(NullHashCache.Instance).Should().BeSameAs(InnerTier.None);
    }

    [Fact]
    public void A_shared_tier_is_shared_and_exposes_the_capabilities_the_cache_implements()
    {
        var cache = FullFeatured();
        var options = new InMemoryRedisCacheOptions { PeerFieldUpdates = true, PeerFieldUpdateMaxFields = 7, PeerFieldUpdateMaxBytes = 99 };

        var sut = InnerTier.For(cache, options);

        sut.Should().BeOfType<SharedInnerTier>();
        sut.IsShared.Should().BeTrue();
        sut.Shared.Should().BeSameAs(cache);
        sut.Versioned.Should().BeSameAs(cache);
        sut.Connection.Should().BeSameAs(cache);
        sut.PeerLimits.Should().Be(new PeerFieldLimits(7, 99));
    }

    [Fact]
    public void A_shared_tier_without_capabilities_reports_none()
    {
        var sut = InnerTier.For(Substitute.For<IHashCache>(), new InMemoryRedisCacheOptions { PeerFieldUpdates = true });

        sut.IsShared.Should().BeTrue();
        sut.Shared.Should().BeNull();
        sut.Versioned.Should().BeNull();
        sut.Connection.Should().BeNull();
    }

    [Fact]
    public void Versioned_writes_are_off_by_default_and_start_with_peer_field_updates_on()
    {
        var cache = FullFeatured();

        InnerTier.For(cache, new InMemoryRedisCacheOptions()).Versioned.Should().BeNull();
        InnerTier.For(cache, new InMemoryRedisCacheOptions { PeerFieldUpdates = true }).Versioned.Should().BeSameAs(cache);
        InnerTier.For(cache).Versioned.Should().BeNull();
    }

    private static FullFeaturedTier FullFeatured() => new();

    private sealed class FullFeaturedTier : ISharedHashTier, IConnectionState
    {
        public event EventHandler? OnConnectionFailed
        {
            add
            {
                // Never raised by this fake.
            }

            remove
            {
                // Never raised by this fake.
            }
        }

        public event EventHandler? OnConnectionRestored
        {
            add
            {
                // Never raised by this fake.
            }

            remove
            {
                // Never raised by this fake.
            }
        }

        public event EventHandler? OnReconnected
        {
            add
            {
                // Never raised by this fake.
            }

            remove
            {
                // Never raised by this fake.
            }
        }

        public bool IsConnected => true;

        public void Invalidated(CacheKey key)
        {
        }

        public void InvalidatedAll()
        {
        }

        public IDisposable DemandMaster() => Fakes.NoMasterScope.Instance;

        public ValueTask<ICacheEntry<IDictionary<string, T?>>> ReadForAdoptionAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token) =>
            throw new NotSupportedException();

        public ValueTask<VersionedWrite> SetVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, CancellationToken token = default) =>
            throw new NotSupportedException();

        public ValueTask<VersionedWrite> FillVersionedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, PeerFieldLimits limits, bool counted, CancellationToken token = default) =>
            throw new NotSupportedException();

        public ValueTask<VersionedWrite> MergeUncountedAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token) =>
            throw new NotSupportedException();

        public ValueTask<bool> RemoveIfUnreadableAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token) =>
            throw new NotSupportedException();

        public bool TryDecodeFields<T>(IReadOnlyDictionary<string, byte[]?> encoded, CachePolicy? policy, [System.Diagnostics.CodeAnalysis.MaybeNullWhen(false)] out Dictionary<string, T?> values) =>
            throw new NotSupportedException();
    }
}
