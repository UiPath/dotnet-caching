namespace UiPath.Caching.Tests;

public class CacheEntryFactoryTests
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    [Fact]
    public void Works_as_expected()
    {
        var sut = new CacheEntryFactory();
        var value = _fixture.Create<string>();
        var expiration = _fixture.Create<DateTimeOffset>();
        var properties = _fixture.Create<IDictionary<string, string?>>();
        var original = sut.Create(value, expiration, properties);
        original.Value.Should().Be(value);
        original.Expiration.Should().Be(expiration);
        original.Metadata.Should().BeEquivalentTo(properties);
        var newExpiration = _fixture.Create<DateTimeOffset>();
        var newProperties = _fixture.Create<IDictionary<string, string?>>();
        var clone = original.NewEntry(newExpiration, newProperties);
        clone.Expiration.Should().Be(newExpiration);
        clone.Metadata.Should().BeEquivalentTo(newProperties);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(330)]
    [InlineData(-720)]
    [InlineData(840)]
    public void The_plain_entry_shows_its_expiration_with_the_offset_it_was_given(int offsetMinutes)
    {
        var expiration = new DateTimeOffset(2031, 2, 3, 4, 5, 6, 789, TimeSpan.FromMinutes(offsetMinutes)).AddTicks(123);
        var sut = new CacheEntryFactory();

        var entry = sut.Create("v", expiration);

        entry.Expiration.Should().BeExactly(expiration);
        entry.Expiration.Offset.Should().Be(TimeSpan.FromMinutes(offsetMinutes));
        entry.NewEntry(expiration).Expiration.Should().BeExactly(expiration);
        // Equal by the instant, whatever the offset, as two DateTimeOffset values are.
        entry.Should().Be(sut.Create("v", expiration.ToUniversalTime()));
        entry.Should().NotBe(sut.Create("v", expiration.AddTicks(1)));
    }

    [Fact]
    public void The_plain_entry_keeps_the_ends_of_the_range()
    {
        var sut = new CacheEntryFactory();

        sut.Create("v", DateTimeOffset.MaxValue).Expiration.Should().BeExactly(DateTimeOffset.MaxValue);
        sut.Create("v", DateTimeOffset.MinValue).Expiration.Should().BeExactly(DateTimeOffset.MinValue);
        var latest = new DateTimeOffset(DateTime.MaxValue.Ticks, TimeSpan.FromHours(14));
        sut.Create("v", latest).Expiration.Should().BeExactly(latest);
        var earliest = new DateTimeOffset(0, TimeSpan.FromHours(-14));
        sut.Create("v", earliest).Expiration.Should().BeExactly(earliest);
    }

    [Fact]
    public void The_plain_entry_has_room_for_its_registration_at_the_size_it_had()
    {
        if (IntPtr.Size != 8)
        {
            return;
        }

        var sut = new CacheEntryFactory();
        var expiration = DateTimeOffset.UnixEpoch;
        const int Count = 1000;
        var entries = new object[Count];
        sut.Create("v", expiration);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < Count; i++)
        {
            entries[i] = sut.Create("v", expiration);
        }

        var each = (GC.GetAllocatedBytesForCurrentThread() - before) / Count;

        each.Should().Be(72);
        var entry = (CacheEntryFactory.LocalEntry)entries[0];
        var registration = new object();
        entry.Registration.Should().BeNull();
        entry.TryRegister(registration, null).Should().BeTrue();
        entry.TryRegister(new object(), null).Should().BeFalse();
        entry.Registration.Should().BeSameAs(registration);
        // Not part of what makes two entries equal.
        entry.Should().Be(sut.Create("v", expiration));
    }

    [Fact]
    public void An_untracked_entry_ignores_a_read_mark()
    {
        var entry = new CacheEntryFactory().Create("v", DateTimeOffset.MaxValue).Should().BeAssignableTo<ILocalEntry>().Subject;
        entry.Track(false);

        entry.MarkRead(5);

        entry.IsTracked.Should().BeFalse();
        entry.LastRead.Should().Be(ILocalEntry.NeverRead);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Local_deadlines_and_peer_refresh_sequences_share_storage(bool observed)
    {
        var expiration = DateTimeOffset.UnixEpoch;
        var entry = (ILocalEntry)(observed
            ? CacheEntryFactory.CreateObserved("v", expiration, new ObservedBounds(1, 2))
            : new CacheEntryFactory().Create("v", expiration));
        const long refresh = 42;

        entry.LocalDeadline = DateTimeOffset.MaxValue;
        entry.LocalDeadline.Should().Be(DateTimeOffset.MaxValue);
        entry.ReplacedBy.Should().Be(ILocalEntry.NoRefresh);

        entry.ReplacedBy = refresh;
        entry.ReplacedBy.Should().Be(refresh);
        entry.LocalDeadline.Should().Be(DateTimeOffset.MinValue);

        entry.LocalDeadline = DateTimeOffset.MaxValue;
        entry.ReplacedBy.Should().Be(refresh, "a deadline does not hide what was built over the entry");
        entry.LocalDeadline.Should().Be(DateTimeOffset.MinValue);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_entry_is_numbered_once_and_a_deadline_does_not_stand_in_the_way(bool deadline)
    {
        var entry = new CacheEntryFactory().Create("v", DateTimeOffset.UnixEpoch).Should().BeAssignableTo<ILocalEntry>().Subject;
        if (deadline)
        {
            entry.LocalDeadline = DateTimeOffset.MaxValue;
        }

        var numbers = 6L;
        entry.NumberReplacement(ref numbers);
        entry.NumberReplacement(ref numbers);

        entry.ReplacedBy.Should().Be(7);
        numbers.Should().Be(7);
    }

    [Fact]
    public void An_untracked_entry_that_is_tracked_again_takes_read_marks()
    {
        var entry = new CacheEntryFactory().Create("v", DateTimeOffset.MaxValue).Should().BeAssignableTo<ILocalEntry>().Subject;
        entry.Track(false);

        entry.Track(true);
        entry.MarkRead(5);

        entry.IsTracked.Should().BeTrue();
        entry.LastRead.Should().Be(5);
    }

    [Fact]
    public void Tracking_an_entry_again_keeps_its_read_mark()
    {
        var entry = new CacheEntryFactory().Create("v", DateTimeOffset.MaxValue).Should().BeAssignableTo<ILocalEntry>().Subject;
        entry.MarkRead(5);

        entry.Track(true);

        entry.LastRead.Should().Be(5);
    }

    [Fact]
    public void A_tracked_entry_takes_a_read_mark()
    {
        var entry = new CacheEntryFactory().Create("v", DateTimeOffset.MaxValue).Should().BeAssignableTo<ILocalEntry>().Subject;

        entry.MarkRead(5);

        entry.IsTracked.Should().BeTrue();
        entry.LastRead.Should().Be(5);
    }
}
