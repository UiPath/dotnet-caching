using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The write stamp in the entry frame and in a tombstone: its layout, who reads it, and when a cache writes one.</summary>
public class WriteStampFrameTests
{
    private const long Stamp = 1_800_000_000_123;

    // The size on main, before the stamp: a read holds a frame, and every box that returns one grows with it.
    private const int EntryFrameSize = 104;
    private static readonly DateTimeOffset Expiration = DateTimeOffset.FromUnixTimeMilliseconds(1_725_001_002_003);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 10, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(Start);
    private readonly Gate _gate = new();

    private static ReadOnlySpan<byte> Inner => """{"value":123}"""u8;

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    [InlineData(0x10)]
    [InlineData(0x12)]
    [InlineData(0x14)]
    [InlineData(0x16)]
    public void Each_flag_combination_round_trips_with_a_stamp_and_the_head_writer_agrees(byte flags)
    {
        var deadline = (flags & 0x10) != 0;
        var window = (flags & 1) == 0 ? TimeSpan.Zero : Window;
        var validators = EntryValidators.From((flags & 4) == 0 ? null : "\"café\"", (flags & 2) == 0 ? null : Expiration.AddDays(-1));
        var etagLength = EntryFrame.MeasureETag(validators?.ETag, out _);
        var whole = deadline
            ? EntryFrame.WriteDeadline(Inner, Expiration, validators, etagLength, Stamp)
            : EntryFrame.Write(Inner, Expiration, window, validators, etagLength, Stamp);

        var length = EntryFrame.HeadLengthOf(window, deadline, validators, etagLength, Stamp);
        var pieces = new byte[length + Inner.Length];
        EntryFrame.WriteHead(pieces.AsSpan(0, length), Expiration, window, deadline, validators, etagLength, Stamp);
        Inner.CopyTo(pieces.AsSpan(length));

        whole[2].Should().Be((byte)(flags | 0x20));
        pieces.Should().Equal(whole);
        EntryFrame.TryRead(whole, out var frame).Should().BeTrue();
        EntryFrame.TryReadWriteStamp(whole, out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp);
        frame.Inner.ToArray().Should().Equal(Inner.ToArray());
        frame.HasWindow.Should().Be(window > TimeSpan.Zero);
        frame.LastModified.Should().Be((flags & 2) == 0 ? null : Expiration.AddDays(-1));
        frame.ETag.Should().Be((flags & 4) == 0 ? null : "\"café\"");
        if (flags != 0)
        {
            var plain = deadline
                ? EntryFrame.WriteDeadline(Inner, Expiration, validators, etagLength)
                : EntryFrame.Write(Inner, Expiration, window, validators, etagLength);
            whole.Length.Should().Be(plain.Length + sizeof(long), "the stamp is 8 bytes at the end of the head");
            EntryFrame.MaxHeadLength(new FrameSpec(window, validators) { Deadline = deadline, ETagLength = etagLength, Stamps = true })
                .Should().Be(length);
        }
    }

    [Fact]
    public void A_frame_a_read_holds_carries_no_stamp_field_so_a_read_and_the_boxes_that_hold_it_stay_their_size()
    {
        System.Runtime.CompilerServices.Unsafe.SizeOf<EntryFrame>().Should().Be(EntryFrameSize);
    }

    [Fact]
    public void A_frame_written_without_a_stamp_reads_with_no_stamp()
    {
        var bytes = EntryFrame.Write(Inner, Expiration, Window, null);

        EntryFrame.TryReadWriteStamp(bytes, out var stamp).Should().BeTrue();
        stamp.Should().BeNull();
    }

    [Fact]
    public void A_reader_of_the_grammar_before_the_stamp_takes_a_stamped_frame_for_no_frame()
    {
        var stamped = EntryFrame.Write(Inner, Expiration, Window, null, 0, Stamp);
        var plain = EntryFrame.Write(Inner, Expiration, Window, null, 0);

        BeforeTheStamp(plain).Should().BeTrue();
        BeforeTheStamp(stamped).Should().BeFalse("flag 32 is outside the flags that reader knows");
        EntryFrame.TryRead(stamped, out _).Should().BeTrue();

        static bool BeforeTheStamp(byte[] bytes) => bytes.Length >= 3 && bytes[0] == 0x0E && bytes[1] == 1 && bytes[2] is > 0 and <= 31;
    }

    [Theory]
    [InlineData("0E0120", true)]
    [InlineData("0E0140", false)]
    [InlineData("0E013F", true)]
    public void LooksFramed_knows_the_stamp_flag(string hex, bool expected) =>
        EntryFrame.LooksFramed(Convert.FromHexString(hex)).Should().Be(expected);

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public void A_stamp_that_is_not_positive_is_no_frame(long stamp)
    {
        byte[] bytes = [0x0E, 1, 0x20, .. BitConverter.GetBytes(stamp), 1, 2, 3];

        EntryFrame.TryRead(bytes, out _).Should().BeFalse();
    }

    [Fact]
    public void A_truncated_stamp_is_no_frame() =>
        EntryFrame.TryRead(new byte[] { 0x0E, 1, 0x20, 1, 2, 3 }, out _).Should().BeFalse();

    [Fact]
    public void Ten_thousand_stamps_in_one_millisecond_all_carry_the_clock_reading()
    {
        var sut = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));

        var stamps = Enumerable.Range(0, 10_000).Select(_ => sut.Now()).Distinct().ToArray();

        stamps.Should().Equal(Start.ToUnixTimeMilliseconds());
    }

    [Theory]
    [InlineData(0L, 0L, true)]
    [InlineData(500L, 0L, true)]
    [InlineData(-500L, 0L, true)]
    [InlineData(1000L, 0L, true)]
    [InlineData(1001L, 0L, false)]
    [InlineData(-1001L, 0L, false)]
    [InlineData(400L, 400L, true)]
    [InlineData(600L, 900L, false)]
    public void A_sample_is_usable_while_the_offset_and_half_the_round_trip_stay_within_the_cut(long offset, long roundTrip, bool usable)
    {
        var sut = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));
        var before = sut.Now();

        sut.Observe(before + (roundTrip / 2) + offset, before, before + roundTrip);

        sut.Usable.Should().Be(usable);
        sut.OffsetMilliseconds.Should().Be(offset);
    }

    [Fact]
    public void With_no_sample_or_an_old_one_the_clock_is_not_usable()
    {
        var sut = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));
        sut.Usable.Should().BeFalse("no sample counts as above the cut");
        sut.OffsetMilliseconds.Should().BeNull();

        sut.Observe(sut.Now(), sut.Now(), sut.Now());
        sut.Usable.Should().BeTrue();
        _clock.Advance(TimeSpan.FromSeconds(30));
        sut.Usable.Should().BeTrue();
        _clock.Advance(TimeSpan.FromMilliseconds(1));
        sut.Usable.Should().BeFalse("a sample older than the limit counts as none");

        sut.Observe(sut.Now(), sut.Now(), sut.Now());
        sut.Usable.Should().BeTrue();
    }

    [Fact]
    public void A_stamped_tombstone_is_a_tombstone_to_the_old_reader_and_tells_its_stamp()
    {
        var bytes = TombstoneValue.Create(30_000, Stamp, 0xABCD);

        TombstoneValue.TryRead(bytes, out var grace).Should().BeTrue();
        grace.Should().Be(30_000);
        TombstoneValue.IsHead(bytes).Should().BeTrue();
        TombstoneValue.TryReadStamp(bytes, out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp);
    }

    [Fact]
    public void The_layout_of_a_stamped_nonce_is_the_top_bit_47_bits_of_milliseconds_and_16_random_bits()
    {
        var bytes = TombstoneValue.Create(30_000, 1_800_000_000_000, 0xABCD);

        System.Text.Encoding.ASCII.GetString(bytes, 1, bytes.Length - 1).Should().Be("30000:81a3185c5000abcd");
    }

    [Fact]
    public void A_tombstone_with_a_random_nonce_has_no_stamp_whatever_the_nonce()
    {
        TombstoneValue.TryReadStamp(TombstoneValue.Create(30_000, 0x7FFF_FFFF_FFFF_FFFF), out _).Should().BeFalse("the largest random nonce has the top bit clear");
        TombstoneValue.TryReadStamp(TombstoneValue.Create(30_000, 0), out _).Should().BeFalse();
        TombstoneValue.TryReadStamp(TombstoneValue.Create(30_000), out _).Should().BeFalse();
        TombstoneValue.TryReadStamp("not a tombstone", out _).Should().BeFalse();
    }

    [Fact]
    public void Two_stamped_tombstones_of_one_millisecond_differ_by_their_random_bits()
    {
        TombstoneValue.Create(30_000, Stamp, 1).Should().NotEqual(TombstoneValue.Create(30_000, Stamp, 2));
        TombstoneValue.Create(30_000, Stamp, 1).Should().Equal(TombstoneValue.Create(30_000, Stamp, 1));
    }

    [Fact]
    public void A_write_carries_the_stamp_the_gate_gives_and_a_closed_gate_carries_none()
    {
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });
        var spec = cache.FrameFor(null);
        spec.Stamps.Should().BeTrue();

        _gate.Given = Stamp;
        var (stored, _) = cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), spec);
        EntryFrame.TryRead((byte[])stored!, out var frame).Should().BeTrue();
        Stamped(stored).Should().Be(Stamp);
        frame.Inner.ToArray().Should().Equal(Inner.ToArray());

        _gate.Given = 0;
        var (plain, _) = cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), spec);
        ((byte[])plain!).Should().Equal(Inner.ToArray(), "nothing else asks for a frame, so the value goes out as it is");
    }

    [Fact]
    public void A_spec_for_a_read_asks_the_gate_for_no_stamp_and_a_write_asks_it_once()
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });

        var spec = cache.FrameFor(null);
        _ = cache.FrameFor(null);

        _gate.StampReads.Should().Be(0, "a read or a hit takes the window of the spec and discards a stamp, so it takes none");
        _gate.AllowedReads.Should().Be(2);

        _ = cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), spec);

        _gate.StampReads.Should().Be(1);
        _gate.AllowedReads.Should().Be(2, "the two FrameFor calls asked; a stamped write does not ask the gate again");
    }

    [Fact]
    public void A_set_is_stamped_at_the_set_and_a_fill_at_the_start_of_its_generator()
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });
        var spec = cache.FrameFor(null);
        var until = _clock.GetUtcNow().AddMinutes(1);

        Stamped(cache.FramedUntil((RedisValue)Inner.ToArray(), until, spec).Stored).Should().Be(Stamp, "a set takes the clock reading as it stores");
        Stamped(cache.FramedUntil((RedisValue)Inner.ToArray(), until, spec, age: TimeSpan.FromSeconds(5)).Stored).Should().Be(Stamp - 5_000, "a fill is stamped when its generator started");
        Stamped(cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), spec, age: TimeSpan.FromMilliseconds(250)).Stored).Should().Be(Stamp - 250);
        Stamped(cache.FramedUntil((RedisValue)Inner.ToArray(), until, spec, age: TimeSpan.FromSeconds(5), stamp: Stamp + 7).Stored).Should().Be(Stamp + 7, "a replay writes the stamp of its note as it is");
    }

    [Fact]
    public async Task A_get_or_add_is_stamped_when_its_generator_started_though_the_clock_moves_during_it()
    {
        var sent = new List<byte[]>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = false }, Capturing(sent));
        _gate.Source = () => _clock.GetUtcNow().ToUnixTimeMilliseconds();
        var started = _clock.GetUtcNow().ToUnixTimeMilliseconds();

        Task<string?> Generate(CancellationToken token)
        {
            _clock.Advance(TimeSpan.FromSeconds(5));
            return Task.FromResult<string?>("generated");
        }

        var value = await cache.GetOrAddAsync<string>("k", Generate, TimeSpan.FromMinutes(1), TestContext.Current.CancellationToken);

        value.Should().Be("generated");
        sent.Should().ContainSingle();
        Stamped(sent[0]).Should().Be(started, "the value was read from its origin when the generator started, five seconds before it was stored");
    }

    [Fact]
    public async Task A_batch_get_or_add_is_stamped_when_its_generator_started_though_the_clock_moves_during_it()
    {
        var sent = new List<byte[]>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = false }, Capturing(sent));
        _gate.Source = () => _clock.GetUtcNow().ToUnixTimeMilliseconds();
        var started = _clock.GetUtcNow().ToUnixTimeMilliseconds();

        Task<KeyValuePair<int, string?>[]> Generate(int[] states, CancellationToken token)
        {
            _clock.Advance(TimeSpan.FromSeconds(5));
            return Task.FromResult(states.Select(s => new KeyValuePair<int, string?>(s, "generated")).ToArray());
        }

        _ = await cache.GetOrAddAsync<string, int>([new KeyValuePair<CacheKey, int>("k", 1)], Generate, TimeSpan.FromMinutes(1), null, TestContext.Current.CancellationToken);

        sent.Should().ContainSingle();
        Stamped(sent[0]).Should().Be(started);
    }

    [Fact]
    public void A_removal_leaves_a_stamped_nonce_while_the_gate_gives_a_stamp_and_a_random_one_otherwise()
    {
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });

        _gate.Given = Stamp;
        TombstoneValue.TryReadStamp(cache.NewTombstone(TimeSpan.FromSeconds(30)), out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp);

        _gate.Given = 0;
        for (var i = 0; i < 32; i++)
        {
            var old = cache.NewTombstone(TimeSpan.FromSeconds(30));
            TombstoneValue.TryReadStamp(old, out _).Should().BeFalse("with no stamp the nonce is the old random one, which has its top bit clear");
            TombstoneValue.Is(old).Should().BeTrue();
        }
    }

    [Fact]
    public async Task A_value_framed_for_the_stamp_alone_is_sent_by_one_SET_and_read_back_by_one_GET()
    {
        _gate.Given = Stamp;
        var database = Substitute.For<IDatabase>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true }, database);
        byte[]? sent = null;
        database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Do<RedisValue>(v => sent = (byte[]?)v), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);

        await cache.SetAsync("k", "v", TimeSpan.FromMinutes(1), policy: null, TestContext.Current.CancellationToken);

        database.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IDatabase.StringSetAsync)).Should().Be(1);
        sent.Should().NotBeNull();
        sent![2].Should().Be(0x20, "the stamp is the only thing the frame carries");
        EntryFrame.TryRead(sent, out var frame).Should().BeTrue();
        EntryFrame.TryReadWriteStamp(sent, out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp);
        frame.HasWindow.Should().BeFalse();

        database.ClearReceivedCalls();
        database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns((RedisValue)sent);

        var value = await cache.GetAsync<string>("k", policy: null, TestContext.Current.CancellationToken);

        value.Should().Be("v");
        database.ReceivedCalls().Select(c => c.GetMethodInfo().Name).Should().Equal(nameof(IDatabase.StringGetAsync));
    }

    [Fact]
    public void With_the_option_off_a_gate_that_offers_a_stamp_changes_nothing()
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true });

        var spec = cache.FrameFor(null);

        spec.Stamps.Should().BeFalse();
        spec.IsNone.Should().BeTrue();
        _gate.StampReads.Should().Be(0);
    }

    [Theory]
    [InlineData(false, true, FormatNegotiationMode.Auto)]
    [InlineData(true, false, FormatNegotiationMode.Auto)]
    [InlineData(true, true, FormatNegotiationMode.Force)]
    public void The_option_needs_frames_a_tombstone_and_negotiation_that_is_not_forced(bool metadata, bool tombstone, FormatNegotiationMode mode)
    {
        var options = new RedisCacheOptions { EntryMetadataEnabled = metadata, WriteStamp = true, FormatNegotiation = { Mode = mode } };
        if (tombstone)
        {
            options.RemoveTombstone = TimeSpan.FromSeconds(30);
        }

        var act = () => Cache(options);

        act.Should().Throw<InvalidOperationException>().WithMessage("*WriteStamp*");
    }

    [Fact]
    public void A_send_drops_the_stamp_of_a_frame_built_while_the_stamp_gate_was_open()
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });
        var until = _clock.GetUtcNow().AddMinutes(1);
        var anchor = default(WriteAnchor);
        var stampOnly = cache.FrameFor(null);
        var windowed = new FrameSpec(Window, null) { Stamps = true };
        var (stampedOnly, life) = cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), stampOnly);
        var (stampedWindowed, _) = cache.Framed((RedisValue)Inner.ToArray(), TimeSpan.FromMinutes(1), windowed);
        Stamped(stampedOnly).Should().Be(Stamp);
        Stamped(stampedWindowed).Should().Be(Stamp);

        _gate.StampOpen = false;

        ((byte[])cache.SendForm(stampedOnly, life).Bytes!).Should().Equal(Inner.ToArray(), "a frame with nothing else to say is the value as it is");
        ((byte[])cache.SendFormUntil(stampedOnly, until).Bytes!).Should().Equal(Inner.ToArray());
        ((byte[])cache.SendFormLeft(stampedOnly, until, anchor)!.Value.Bytes!).Should().Equal(Inner.ToArray());
        ((byte[])RedisCache.SendForm(stampedOnly, life, new RedisCache.SendGate(true, false)).Bytes!).Should().Equal(Inner.ToArray());
        foreach (var bytes in new[] { cache.SendForm(stampedWindowed, life).Bytes, cache.SendFormUntil(stampedWindowed, until).Bytes, cache.SendFormLeft(stampedWindowed, until, anchor)!.Value.Bytes })
        {
            Stamped(bytes).Should().BeNull("the stamp is gone");
            EntryFrame.TryRead((byte[])bytes!, out var frame).Should().BeTrue("the window stays");
            frame.Window.Should().Be(Window);
            frame.Inner.ToArray().Should().Equal(Inner.ToArray());
        }

        _gate.StampOpen = true;
        Stamped(cache.SendForm(stampedWindowed, life).Bytes).Should().Be(Stamp, "an open gate sends the stamp");
    }

    [Fact]
    public async Task A_retried_send_asks_the_stamp_gate_again_and_the_second_attempt_goes_out_without_the_stamp()
    {
        _gate.Given = Stamp;
        var sent = new List<byte[]>();
        var retrying = new RetryingPipeline(() => _gate.StampOpen = false);
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true }, Capturing(sent), retrying);

        await cache.SetAsync("k", "v", TimeSpan.FromMinutes(1), policy: null, TestContext.Current.CancellationToken);

        sent.Should().HaveCount(2);
        Stamped(sent[0]).Should().Be(Stamp);
        sent[1].Should().NotBeNull();
        EntryFrame.LooksFramed(sent[1]).Should().BeFalse("the stamp was all the frame said, and the gate took it back before the retry");
        System.Text.Encoding.UTF8.GetString(sent[1]).Should().Contain("v");
    }

    [Fact]
    public async Task A_retried_batch_set_asks_the_stamp_gate_again_for_every_key_it_sends()
    {
        _gate.Given = Stamp;
        var sent = new List<byte[]>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true }, Capturing(sent), new RetryingPipeline(() => _gate.StampOpen = false));

        await cache.SetAsync<string>([new("a", "1"), new("b", "2")], TimeSpan.FromMinutes(1), policy: null, TestContext.Current.CancellationToken);

        sent.Should().HaveCount(4);
        sent.Take(2).Select(b => Stamped((RedisValue)b)).Should().OnlyContain(v => v == Stamp);
        sent.Skip(2).Select(b => EntryFrame.TryReadWriteStamp(b, out _)).Should().OnlyContain(has => !has, "the gate closed before the second attempt, which sent the values without a stamp");
    }

    [Fact]
    public async Task A_retried_batch_fill_asks_the_stamp_gate_again_for_every_key_it_sends()
    {
        _gate.Given = Stamp;
        var sent = new List<byte[]>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = false }, Capturing(sent), new RetryingPipeline(() => _gate.StampOpen = false));
        var deadline = _clock.GetUtcNow().AddMinutes(1);

        _ = await cache.TryFillManyAsync<string>([new("a", "1"), new("b", "2")], deadline, null, TestContext.Current.CancellationToken);

        sent.Should().HaveCount(4);
        sent.Take(2).Select(b => Stamped((RedisValue)b)).Should().OnlyContain(v => v == Stamp);
        sent.Skip(2).Select(b => EntryFrame.TryReadWriteStamp(b, out _)).Should().OnlyContain(has => !has);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public void A_stamp_given_to_the_frame_is_written_only_while_both_gates_are_open(bool framesOpen, bool stampOpen)
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });
        var spec = new FrameSpec(Window, null) { Stamps = true };
        var until = _clock.GetUtcNow().AddMinutes(1);
        _gate.FramesOpen = framesOpen;
        _gate.StampOpen = stampOpen;

        var stored = cache.FramedUntil((RedisValue)Inner.ToArray(), until, spec, stamp: Stamp + 7).Stored;

        Stamped(stored).Should().BeNull();
        _gate.FramesOpen = true;
        _gate.StampOpen = true;
        Stamped(cache.FramedUntil((RedisValue)Inner.ToArray(), until, spec, stamp: Stamp + 7).Stored).Should().Be(Stamp + 7);
    }

    [Theory]
    [InlineData(0L, 1000L, true)]
    [InlineData(0L, -1000L, true)]
    [InlineData(0L, 1001L, false)]
    [InlineData(0L, -1001L, false)]
    [InlineData(400L, 800L, true)]
    [InlineData(400L, 801L, false)]
    public void A_step_of_the_wall_clock_after_a_sample_counts_against_the_cut_with_the_sample_s_own_uncertainty(long roundTrip, long stepMilliseconds, bool usable)
    {
        var sut = new WriteStampClock(_clock, TimeSpan.FromSeconds(30));
        var before = sut.Now();
        _clock.Advance(TimeSpan.FromMilliseconds(roundTrip));
        sut.Observe(before + (roundTrip / 2), before, sut.Now());
        _clock.Advance(TimeSpan.FromSeconds(10));
        sut.Stamp().Should().Be(sut.Now(), "with the two clocks moving alike the sample still holds");

        _clock.StepUtc(TimeSpan.FromMilliseconds(stepMilliseconds));

        (sut.Stamp() != 0).Should().Be(usable);
        sut.Usable.Should().Be(usable);
        sut.Observe(sut.Now(), sut.Now(), sut.Now());
        sut.Usable.Should().BeTrue("the next sample is taken on the stepped clock");
    }

    [Fact]
    public void Two_removals_of_one_node_in_one_millisecond_never_leave_equal_bytes()
    {
        _gate.Given = Stamp;
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true });

        var distinct = Enumerable.Range(0, 2_000).Select(_ => Convert.ToHexString((byte[])cache.NewTombstone(TimeSpan.FromSeconds(30))!)).Distinct().Count();

        distinct.Should().Be(2_000, "random bits would collide in a batch this size, and a compare-and-swap of a tombstone reads equal bytes as no change");
    }

    [Fact]
    public async Task A_get_or_add_reads_no_clock_for_the_age_of_its_generator_when_the_option_is_off()
    {
        _gate.Given = Stamp;
        var counting = new CountingClock(_clock);
        var sent = new List<byte[]>();
        var off = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), ReadScriptsEnabled = false }, Capturing(sent), clock: counting);
        var on = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = false }, Capturing(sent), clock: counting);
        var windowed = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromHours(1) };
        Task<string?> Generate(CancellationToken token) => Task.FromResult<string?>("generated");
        _ = await off.GetOrAddAsync<string>("warm", Generate, TimeSpan.FromMinutes(1), windowed, TestContext.Current.CancellationToken);
        _ = await on.GetOrAddAsync<string>("warm", Generate, TimeSpan.FromMinutes(1), windowed, TestContext.Current.CancellationToken);

        counting.Reset();
        _ = await off.GetOrAddAsync<string>("k", Generate, TimeSpan.FromMinutes(1), windowed, TestContext.Current.CancellationToken);
        var withOff = counting.Reads;
        counting.Reset();
        _ = await on.GetOrAddAsync<string>("k", Generate, TimeSpan.FromMinutes(1), windowed, TestContext.Current.CancellationToken);
        var withOn = counting.Reads;

        withOff.Should().BeLessThan(withOn, "a write with no stamp needs no reading of the age of its generator");
    }

    [Fact]
    public async Task A_batch_asks_the_stamp_gate_once_for_all_its_keys()
    {
        _gate.Given = Stamp;
        var sent = new List<byte[]>();
        var cache = Cache(new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = false }, Capturing(sent));
        var deadline = _clock.GetUtcNow().AddMinutes(1);
        var before = _gate.StampReads;

        _ = await cache.TryFillManyAsync<string>([new("a", "1"), new("b", "2"), new("c", "3"), new("d", "4")], deadline, null, TestContext.Current.CancellationToken);

        (_gate.StampReads - before).Should().Be(1, "one stamp check for the four keys of the batch");
        sent.Should().HaveCountGreaterThanOrEqualTo(4);
        sent.Take(4).Select(b => Stamped((RedisValue)b)).Should().OnlyContain(v => v == Stamp);
    }

    private static IDatabase Capturing(List<byte[]> sent)
    {
        var database = Substitute.For<IDatabase>();
        database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Do<RedisValue>(v => sent.Add((byte[])v!)), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        var batch = Substitute.For<IBatch>();
        batch.StringSetAsync(Arg.Any<RedisKey>(), Arg.Do<RedisValue>(v => sent.Add((byte[])v!)), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        database.CreateBatch(Arg.Any<object>()).Returns(batch);
        var transaction = Substitute.For<ITransaction>();
        transaction.StringSetAsync(Arg.Any<RedisKey>(), Arg.Do<RedisValue>(v => sent.Add((byte[])v!)), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        database.CreateTransaction(Arg.Any<object>()).Returns(transaction);
        database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>()).Returns(call => Task.FromResult(new RedisValue[call.Arg<RedisKey[]>().Length]));
        return database;
    }

    private static long? Stamped(RedisValue stored) => EntryFrame.TryReadWriteStamp((byte[])stored!, out var stamp) ? stamp : null;

    private RedisCache Cache(RedisCacheOptions options, IDatabase? database = null, IResiliencePipeline? pipeline = null, TimeProvider? clock = null)
    {
        var connector = Substitute.For<IRedisConnector>();
        if (database is not null)
        {
            connector.Database.Returns(database);
        }

        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(7, 4));
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(pipeline ?? EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            options,
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            clock ?? _clock,
            NullLogger<RedisCache>.Instance)
        {
            FrameWrites = _gate,
        };
    }

    private sealed class RetryingPipeline(Action between) : IResiliencePipeline
    {
        public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            _ = await callback(cancellationToken);
            between();
            return await callback(cancellationToken);
        }

        public async ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            _ = await callback(state, cancellationToken);
            between();
            return await callback(state, cancellationToken);
        }
    }

    private sealed class CountingClock(TimeProvider inner) : TimeProvider
    {
        private int _reads;

        public int Reads => Volatile.Read(ref _reads);

        public override long TimestampFrequency => inner.TimestampFrequency;

        public void Reset() => Volatile.Write(ref _reads, 0);

        public override DateTimeOffset GetUtcNow()
        {
            Interlocked.Increment(ref _reads);
            return inner.GetUtcNow();
        }

        public override long GetTimestamp()
        {
            Interlocked.Increment(ref _reads);
            return inner.GetTimestamp();
        }
    }

    private sealed class Gate : IEntryFrameWrites
    {
        private int _stampReads;
        private int _allowedReads;

        public long Given { get; set; }

        /// <summary>Takes the stamp from a clock when set, in place of <see cref="Given"/>.</summary>
        public Func<long>? Source { get; set; }

        public int StampReads => Volatile.Read(ref _stampReads);

        /// <summary>Whether frames may go out; the stamp gate is separate.</summary>
        public bool FramesOpen { get; set; } = true;

        /// <summary>Whether a frame may carry a stamp when it is sent.</summary>
        public bool StampOpen { get; set; } = true;

        public bool Configured => true;

        public int AllowedReads => Volatile.Read(ref _allowedReads);

        public bool Allowed
        {
            get
            {
                Interlocked.Increment(ref _allowedReads);
                return FramesOpen;
            }
        }

        public bool StampAllowed => StampOpen;

        public long WriteStampNow()
        {
            Interlocked.Increment(ref _stampReads);
            return Source?.Invoke() ?? Given;
        }
    }
}
