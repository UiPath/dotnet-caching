using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;

public sealed class ExtendableEntrySetterTests : IDisposable
{
    private const string Name = "k";

    private static readonly TimeSpan Short = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Long = TimeSpan.FromHours(1);
    private static readonly TimeSpan Cap = TimeSpan.FromMinutes(5);

    private readonly ManualTimeProvider _clock = new();
    private readonly RemovingCache _memory;
    private readonly LocalMemorySetter _sut;

    public ExtendableEntrySetterTests()
    {
        var options = new InMemoryRedisCacheOptions();
        _memory = new RemovingCache(new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(options));
        var tokens = Substitute.For<IChangeTokenFactory>();
        tokens.Create(default!, default!, default!, default!).ReturnsForAnyArgs(NullCacheChangeToken.Instance);
        _sut = new LocalMemorySetter("cache", tokens, Substitute.For<ITopicProvider>(), _memory, NullLogger.Instance, _clock, options, options, Substitute.For<ICachingTelemetryProvider>())
        {
            HoldsMemoryEntry = true,
            RecordsLocalDeadline = true,
        };
    }

    public void Dispose() => _memory.Dispose();

    [Fact]
    public void A_store_hands_the_memory_entry_to_an_extendable_item()
    {
        var item = Item(Short);

        Store(item, Short);

        item.MemoryEntry.Should().NotBeNull();
        item.MemoryEntry!.Value.Should().BeSameAs(item);
    }

    [Fact]
    public void Storing_the_same_item_again_hands_it_the_new_memory_entry_and_the_expiration_of_that_store()
    {
        var item = Item(Short);
        Store(item, Short);
        var first = item.MemoryEntry;

        Store(item, Long);

        item.MemoryEntry.Should().NotBeSameAs(first);
        item.Expiration.Should().Be(After(Long));
        ((ILocalEntry)item).LocalDeadline.Should().Be(After(Long));
    }

    [Fact]
    public void An_extension_moves_the_deadline_of_the_held_entry()
    {
        var item = Item(Short);
        Store(item, Short);

        Extend(Long).Should().BeTrue();

        item.Expiration.Should().Be(After(Long));
        _clock.Advance(Short + Short);
        Held().Should().BeSameAs(item);
    }

    [Fact]
    public void An_extension_to_an_earlier_time_makes_the_entry_leave_then()
    {
        Store(Item(Long), Long);

        Extend(Short).Should().BeTrue();

        _clock.Advance(Short + TimeSpan.FromSeconds(1));
        Held().Should().BeNull();
    }

    [Fact]
    public void An_extension_under_a_local_cap_stops_at_the_cap()
    {
        var item = Item(Short);
        Store(item, Short);
        var capped = After(Cap);

        Extend(Long, Cap).Should().BeTrue();

        item.Expiration.Should().Be(After(Long));
        ((ILocalEntry)item).LocalDeadline.Should().Be(capped);
        _clock.Advance(Cap - TimeSpan.FromSeconds(1));
        Held().Should().BeSameAs(item);
        _clock.Advance(TimeSpan.FromSeconds(2));
        Held().Should().BeNull();
    }

    [Fact]
    public void An_extension_of_an_absent_key_answers_false()
    {
        Extend(Long).Should().BeFalse();

        Held().Should().BeNull();
    }

    [Fact]
    public void An_extension_of_an_entry_removed_meanwhile_answers_false()
    {
        Store(Item(Short), Short);
        _memory.AfterNextLookup = () => _memory.Remove(Name);

        Extend(Long).Should().BeFalse();

        Held().Should().BeNull();
    }

    [Fact]
    public void An_extension_of_an_entry_replaced_meanwhile_answers_false_and_leaves_the_new_entry()
    {
        Store(Item(Short), Short);
        var newer = Item(Short);
        _memory.AfterNextLookup = () => Store(newer, Short);

        Extend(Long).Should().BeFalse();

        Held().Should().BeSameAs(newer);
        newer.Expiration.Should().Be(After(Short));
    }

    [Fact]
    public void An_extension_with_a_cap_that_is_not_positive_answers_false_and_changes_nothing()
    {
        var item = Item(Short);
        Store(item, Short);
        var expiration = item.Expiration;

        Extend(Long, TimeSpan.Zero).Should().BeFalse();

        item.Expiration.Should().Be(expiration);
        ((ILocalEntry)item).LocalDeadline.Should().Be(expiration);
        Held().Should().BeSameAs(item);
    }

    [Fact]
    public void An_extension_of_a_plain_entry_answers_false_and_changes_nothing()
    {
        var item = new CacheEntryFactory().Create("v", After(Short));
        Store(item, Short);

        Extend(Long).Should().BeFalse();

        item.Expiration.Should().Be(After(Short));
        _clock.Advance(Short + TimeSpan.FromSeconds(1));
        Held().Should().BeNull();
    }

    [Fact]
    public void An_extension_does_not_count_as_a_write()
    {
        Store(Item(Short), Short);
        var writes = _sut.Writes;

        Extend(Long).Should().BeTrue();

        _sut.Writes.Should().Be(writes);
    }

    private DateTimeOffset After(TimeSpan lifetime) => _clock.GetUtcNow() + lifetime;

    private CacheEntryFactory.ExtendableCacheEntry<string> Item(TimeSpan lifetime) =>
        (CacheEntryFactory.ExtendableCacheEntry<string>)new CacheEntryFactory(extendable: true).Create("v", After(lifetime));

    private CacheEntryOptions Options(TimeSpan lifetime) => new() { CacheKey = Name, TopicKey = "t", Expiration = After(lifetime) };

    private void Store(ICacheEntry item, TimeSpan lifetime) => _sut.Set(Options(lifetime), item, typeof(string), null).Should().BeTrue();

    private bool Extend(TimeSpan lifetime, TimeSpan? cap = null) => _sut.TryExtendLocal(Options(lifetime), cap, out _);

    private object? Held() => _memory.TryGetValue(Name, out var held) ? held : null;

    // Stands for a write or a removal that lands between an extension's lookup and its move.
    private sealed class RemovingCache(IMemoryCache inner) : IMemoryCache
    {
        public Action? AfterNextLookup { get; set; }

        public Microsoft.Extensions.Caching.Memory.ICacheEntry CreateEntry(object key) => inner.CreateEntry(key);

        public bool TryGetValue(object key, out object? value)
        {
            var found = inner.TryGetValue(key, out value);
            if (AfterNextLookup is { } action)
            {
                AfterNextLookup = null;
                action();
            }

            return found;
        }

        public void Remove(object key) => inner.Remove(key);

        public void Dispose() => inner.Dispose();
    }
}
