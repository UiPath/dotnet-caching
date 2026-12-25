namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class ExtendableEntryTests
{
    private static readonly DateTimeOffset At = new(2030, 1, 1, 12, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset Later = At.AddHours(1);

    [Fact]
    public void The_public_factory_creates_the_plain_entry() =>
        new CacheEntryFactory().Create("v", At).GetType().Should().Be<CacheEntryFactory.CacheEntry<string>>();

    [Fact]
    public void The_extendable_factory_creates_an_entry_with_the_same_value_expiration_and_metadata()
    {
        var metadata = new Dictionary<string, string?> { ["m"] = "1" };

        var entry = Extendable().Create("v", At, metadata);

        entry.GetType().Should().Be<CacheEntryFactory.ExtendableCacheEntry<string>>();
        entry.Value.Should().Be("v");
        ((ICacheEntry)entry).Value.Should().Be("v");
        entry.Found.Should().BeTrue();
        entry.Expiration.Should().Be(At);
        entry.Metadata.Should().BeSameAs(metadata);
    }

    [Fact]
    public void An_extendable_entry_reports_a_moved_expiration()
    {
        var entry = (CacheEntryFactory.ExtendableCacheEntry<string>)Extendable().Create("v", At);

        entry.MoveExpiration(Later);

        entry.Expiration.Should().Be(Later);
    }

    [Fact]
    public void An_extendable_entry_keeps_the_instant_of_an_expiration_with_an_offset()
    {
        var offset = new DateTimeOffset(2030, 1, 1, 12, 0, 0, TimeSpan.FromHours(2));

        var entry = Extendable().Create("v", offset);

        entry.Expiration.Should().Be(offset);
        entry.Expiration.Offset.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public void A_missing_expiration_is_the_maximum() =>
        Extendable().Create("v", At).NewEntry().Expiration.Should().Be(DateTimeOffset.MaxValue);

    [Fact]
    public void Two_extendable_entries_with_the_same_content_are_equal_whatever_memory_entry_they_hold()
    {
        var first = (CacheEntryFactory.ExtendableCacheEntry<string>)Extendable().Create("v", At);
        var second = (CacheEntryFactory.ExtendableCacheEntry<string>)Extendable().Create("v", At);
        first.MemoryEntry = Substitute.For<Microsoft.Extensions.Caching.Memory.ICacheEntry>();

        first.Should().Be(second);
        first.GetHashCode().Should().Be(second.GetHashCode());
    }

    [Fact]
    public void A_copy_holds_no_memory_entry_and_keeps_the_type()
    {
        var entry = (CacheEntryFactory.ExtendableCacheEntry<string>)Extendable().Create("v", At);
        entry.MemoryEntry = Substitute.For<Microsoft.Extensions.Caching.Memory.ICacheEntry>();

        var copy = entry.NewEntry(Later);

        copy.Should().BeOfType<CacheEntryFactory.ExtendableCacheEntry<string>>().Which.MemoryEntry.Should().BeNull();
        copy.Expiration.Should().Be(Later);
    }

    [Fact]
    public void An_extendable_entry_allocates_what_the_plain_entry_allocates()
    {
        var plain = new CacheEntryFactory();
        var extendable = Extendable();

        AllocatedBy(() => extendable.Create("v", At)).Should().Be(AllocatedBy(() => plain.Create("v", At)));
        AllocatedBy(() => extendable.Create(1, At)).Should().Be(AllocatedBy(() => plain.Create(1, At)));
    }

    private static CacheEntryFactory Extendable() => new(extendable: true);

    private static long AllocatedBy(Func<object> create)
    {
        var fewest = long.MaxValue;
        for (var round = 0; round < 10; round++)
        {
            for (var i = 0; i < 1_000; i++)
            {
                GC.KeepAlive(create());
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < 1_000; i++)
            {
                GC.KeepAlive(create());
            }

            fewest = Math.Min(fewest, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        return fewest;
    }
}
