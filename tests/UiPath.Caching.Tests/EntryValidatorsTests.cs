namespace UiPath.Caching.Tests;

public class EntryValidatorsTests
{
    [Fact]
    public void It_reads_as_a_dictionary_of_the_validators_it_has()
    {
#pragma warning disable CA1859 // The test reads the validators through the dictionary view callers see.
        IDictionary<string, string?> metadata = EntryValidators.From("tag", null)!;
#pragma warning restore CA1859

        metadata.Count.Should().Be(1);
        metadata["etag"].Should().Be("tag");
        metadata.Keys.Should().Equal("etag");
        metadata.Values.Should().Equal("tag");
        Assert.Single(metadata).Should().Be(new KeyValuePair<string, string?>("etag", "tag"));
    }

    [Fact]
    public void It_refuses_changes()
    {
#pragma warning disable CA1859 // The test reads the validators through the dictionary view callers see.
        IDictionary<string, string?> metadata = EntryValidators.From("tag", null)!;
#pragma warning restore CA1859
        var pair = new KeyValuePair<string, string?>("etag", "other");

        Assert.Throws<NotSupportedException>(() => metadata.Add("etag", "other"));
        Assert.Throws<NotSupportedException>(() => { metadata["etag"] = "other"; });
        Assert.Throws<NotSupportedException>(() => metadata.Remove("etag"));
        Assert.Throws<NotSupportedException>(metadata.Clear);
        Assert.Throws<NotSupportedException>(() => metadata.Add(pair));
        Assert.Throws<NotSupportedException>(() => metadata.Remove(pair));
        metadata.IsReadOnly.Should().BeTrue();
    }

    [Fact]
    public void From_returns_null_for_nothing()
    {
        EntryValidators.From(null, null).Should().BeNull();
    }

    [Fact]
    public void Of_reads_the_two_keys_from_any_dictionary()
    {
        var metadata = new Dictionary<string, string?>
        {
            ["etag"] = "tag",
            ["last-modified"] = "2030-01-02T03:04:05.0000000+02:00",
        };

        var validators = EntryValidators.Of(metadata);

        validators.Should().NotBeNull();
        validators!.ETag.Should().Be("tag");
        validators.LastModified.Should().Be(new DateTimeOffset(2030, 1, 2, 1, 4, 5, TimeSpan.Zero));
        validators["last-modified"].Should().Be("2030-01-02T01:04:05.0000000+00:00");
        EntryValidators.Of(validators).Should().BeSameAs(validators);
    }

    [Fact]
    public void Lifetime_can_change_without_becoming_a_dictionary_key()
    {
        var original = EntryValidators.From(null, null, TimeSpan.FromSeconds(10));

        original.Should().NotBeNull();
        var updated = original!.WithLifetime(TimeSpan.FromSeconds(20));

        original.Lifetime.Should().Be(TimeSpan.FromSeconds(10));
        updated.Lifetime.Should().Be(TimeSpan.FromSeconds(20));
        updated.Should().BeEmpty();
    }

    [Fact]
    public void A_rebuilt_entry_keeps_its_validators()
    {
        var validators = EntryValidators.From("tag", null);
        var entry = new CacheEntryFactory().Create("value", DateTimeOffset.MaxValue, validators);

        entry.NewEntry(DateTimeOffset.MinValue).Metadata.Should().BeSameAs(validators);
    }

    [Fact]
    public void A_rebuilt_entry_given_metadata_takes_that_metadata()
    {
        var validators = EntryValidators.From("tag", null);
        var entry = new CacheEntryFactory().Create("value", DateTimeOffset.MaxValue, validators);
        var metadata = new Dictionary<string, string?> { ["other"] = "value" };

        entry.NewEntry(DateTimeOffset.MinValue, metadata).Metadata.Should().BeSameAs(metadata);
    }
}
