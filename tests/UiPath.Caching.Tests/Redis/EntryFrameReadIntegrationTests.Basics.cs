using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

public sealed partial class EntryFrameReadIntegrationTests
{
    // Longer than a frame head, so a proxy that got the whole frame or a part of it would not see these bytes.
    private static readonly string LongValue = new('v', 200);

    public static TheoryData<Read, Scripts> CutTtlReads => Cross([Read.Get, Read.Entry, Read.BatchGet, Read.BatchEntry], [Scripts.Off, Scripts.On, Scripts.Refused]);

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task GetAsync_returns_the_inner_value_of_a_fresh_frame(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task GetCacheEntryAsync_reports_the_logical_expiration_not_the_key_ttl(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), window: TimeSpan.FromHours(1));

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task GetCacheEntryAsync_shows_the_validators_of_a_frame(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        var modified = DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_000);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), validators: EntryValidators.From("\"v1\"", modified));

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        var validators = EntryValidators.Of(entry.Metadata);
        validators!.ETag.Should().Be("\"v1\"");
        validators.LastModified.Should().Be(modified);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task An_expired_frame_is_a_miss_for_GetAsync_for_a_batch_GetAsync_and_for_a_batch_entry_read(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        // Ended a minute ago by its frame expiration; its key keeps the window.
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(-1), keyTtl: Window);

        (await ReadAsync(node, Read.Get, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.BatchGet, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.BatchEntry, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.Entry, key)).Found.Should().BeFalse();
        (await Db.KeyExistsAsync(raw)).Should().BeTrue("an expired frame is no unreadable value");
    }

    // T1, UseKeyDeadline (FR4; teeth-keydeadline-C9strict): judged by its frame expiration alone, the entry would end in an hour.
    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_frame_on_a_key_whose_ttl_was_cut_expires_with_the_key(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1));
        (await Db.KeyExpireAsync(raw, Window + TimeSpan.FromSeconds(10))).Should().BeTrue();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(_time.GetUtcNow().AddSeconds(10), Slack);
    }

    // Judged by its frame expiration alone, the frame is fresh for ten more minutes.
    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_reader_whose_clock_is_behind_reads_a_miss_once_the_key_ttl_is_inside_the_window(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(10), keyTtl: Window - TimeSpan.FromSeconds(10));

        foreach (var read in new[] { Read.Get, Read.Entry, Read.BatchGet, Read.BatchEntry, Read.Probe })
        {
            (await ReadAsync(node, read, key)).Found.Should().BeFalse($"{read} judges by the key's TTL too");
            await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(10), keyTtl: Window - TimeSpan.FromSeconds(10));
        }
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_reader_whose_clock_is_ahead_reads_an_early_miss(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        // The writer's clock was a minute behind: the reader sees the frame expiration already behind it, though the key has an hour.
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(-1), keyTtl: TimeSpan.FromHours(1));

        (await ReadAsync(node, Read.Get, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.Entry, key)).Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(Scripts.Off, false)]
    [InlineData(Scripts.On, false)]
    [InlineData(Scripts.Off, true)]
    [InlineData(Scripts.On, true)]
    public async Task A_finite_or_never_frame_on_a_persisted_key_is_a_miss(Scripts scripts, bool never)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        var inner = node.Encode("A", null);
        await StoreAsync(raw, EntryFrame.Write(inner, never ? DateTimeOffset.MaxValue : _time.GetUtcNow().AddHours(1), Window, null), keyTtl: null);

        foreach (var read in new[] { Read.Get, Read.Entry, Read.BatchGet, Read.BatchEntry })
        {
            (await ReadAsync(node, read, key)).Found.Should().BeFalse($"{read}: a key without an end proves no window");
        }
    }

    [Fact]
    public async Task With_read_scripts_a_framed_key_is_judged_by_its_remaining_ttl_not_by_the_server_clock()
    {
        var node = await NodeAsync(Scripts.On);
        var (key, raw) = await KeyAsync(node);
        // The frame ended by its key 10 minutes ago on the server's clock: the reader is 10 minutes behind the server.
        _time.StepUtc(TimeSpan.FromMinutes(-10));
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window - TimeSpan.FromSeconds(1));

        (await ReadAsync(node, Read.Entry, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.BatchEntry, key)).Found.Should().BeFalse();
        (await ReadAsync(node, Read.Get, key)).Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_value_only_read_of_a_windowed_frame_reads_value_and_ttl_once_more(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        await node.Cache.GetAsync<string>(key, null, Ct);
        node.ClearLog();

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");

        var log = node.Log();
        log[0].Should().Be("GET");
        if (scripts == Scripts.On)
        {
            log.Skip(1).Should().ContainSingle().Which.Should().Match(c => IsScript(c));
        }
        else
        {
            log.Skip(1).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
        }
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_value_only_read_of_a_plain_value_sends_one_command(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _) = await KeyAsync(node);
        await node.Cache.GetAsync<string>(key, null, Ct);
        node.ClearLog();

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("seed");

        node.Log().Should().Equal("GET");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_key_rewritten_between_the_first_read_and_the_second_is_judged_by_the_second(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            await StoreFrameAsync(node, raw, "B", TimeSpan.FromMinutes(-1), keyTtl: Window);
        };

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().BeNull("the second read found an expired frame");
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            await StoreFrameAsync(node, raw, "B", TimeSpan.FromMinutes(1));
        };
        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("B");
    }

    [Theory]
    [MemberData(nameof(CutTtlReads))]
    public async Task A_frame_ended_by_a_cut_ttl_is_never_read_as_fresh_when_the_key_is_rewritten_inside_the_read(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "old", TimeSpan.FromHours(1), keyTtl: Window - TimeSpan.FromSeconds(5));
        node.Redis.BeforeAnchoredRead = () => StorePlainAsync(node, raw, "new", Long);
        node.Redis.AfterAnchoredRead = () => StorePlainAsync(node, raw, "newer", Long);

        var answer = await ReadAsync(node, read, key);

        answer.Value.Should().NotBe("old");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_snapshot_read_of_an_expired_frame_is_Absent_not_Unreadable(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(-1), keyTtl: Window);

        var snapshot = await ((IMigrationCache)node.Redis).ReadSnapshotAsync<string>(key, null, Ct);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Absent);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_layered_cache_keeps_a_fresh_frame_locally_until_its_logical_expiration(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromSeconds(30), keyTtl: TimeSpan.FromHours(1));

        (await node.Layered.GetAsync<string>(key, null, Ct)).Should().Be("A");
        (await HoldsLocalCopyAsync(node, key, raw)).Should().BeTrue();

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromSeconds(30), keyTtl: TimeSpan.FromHours(1));
        _time.Advance(TimeSpan.FromSeconds(31));
        (await HoldsLocalCopyAsync(node, key, raw)).Should().BeFalse("the local copy ended at the logical expiration");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task GetOrAdd_on_the_Redis_only_provider_returns_the_inner_value_of_a_fresh_frame(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));

        var probe = await ReadAsync(node, Read.Probe, key);
        var result = await ReadAsync(node, Read.Result, key);

        probe.Should().Be(new Answer(true, "A", null, false));
        result.Value.Should().Be("A");
        result.Generated.Should().BeFalse();
        result.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_fill_that_meets_a_fresh_frame_reports_its_logical_expiration(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));

        var fill = await ReadAsync(node, Read.Fill, key);

        fill.Fill.Should().Be(FillOutcome.Existed);
        fill.Value.Should().Be("A");
        fill.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_batch_fill_that_meets_a_fresh_frame_reports_its_logical_expiration(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (fresh, freshRaw) = await KeyAsync(node);
        var (expired, expiredRaw) = await KeyAsync(node);
        await StoreFrameAsync(node, freshRaw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        await StoreFrameAsync(node, expiredRaw, "B", TimeSpan.FromMinutes(-1), keyTtl: TimeSpan.FromHours(1));

        var results = await node.Redis.TryFillManyAsync<string>([new(fresh, "filler"), new(expired, "filler")], _time.GetUtcNow() + Long, null, Ct);

        results[0].Outcome.Should().Be(FillOutcome.Existed);
        results[0].Existing.Should().Be("A");
        results[0].Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
        results[1].Outcome.Should().Be(FillOutcome.Added, "an expired frame is absent, so the fill replaces it");
        TryReadFrame(await Db.StringGetAsync(expiredRaw), out _).Should().BeFalse();
    }

    [Theory]
    [InlineData("fresh", Scripts.Off)]
    [InlineData("fresh", Scripts.On)]
    [InlineData("frame-expired", Scripts.Off)]
    [InlineData("frame-expired", Scripts.On)]
    [InlineData("key-expired", Scripts.Off)]
    [InlineData("key-expired", Scripts.On)]
    public async Task RemoveUnreadable_never_deletes_a_windowed_frame(string kind, Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        foreach (var read in new[] { Read.Get, Read.BatchGet, Read.Probe, Read.Entry, Read.BatchEntry })
        {
            var stored = kind switch
            {
                "fresh" => EntryFrame.Write(node.Encode("A", null), _time.GetUtcNow().AddMinutes(1), Window, null),
                "frame-expired" => EntryFrame.Write(node.Encode("A", null), _time.GetUtcNow().AddMinutes(-1), Window, null),
                _ => EntryFrame.Write(node.Encode("A", null), _time.GetUtcNow().AddHours(1), Window, null),
            };
            await StoreAsync(raw, stored, kind switch { "fresh" => Window * 2, "frame-expired" => Window, _ => Window - TimeSpan.FromSeconds(5) });

            var answer = await ReadAsync(node, read, key);

            if (!answer.Generated)
            {
                ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(stored, $"{read} leaves a {kind} frame in place");
            }

            answer.Found.Should().Be(kind == "fresh", read.ToString());
        }
    }

    [Fact]
    public async Task A_subclass_of_the_default_proxy_still_reads_through_its_own_Deserialize()
    {
        var proxy = new CountingJsonProxy();
        var node = await ClientClockNodeAsync(proxy);
        var (key, raw) = await KeyAsync(node);
        (await node.Cache.SetAsync(key, LongValue, Long, Ct)).Should().BeTrue();
        EntryFrame.LooksDeadline((byte[]?)await Db.StringGetAsync(raw)).Should().BeTrue("the value is read from a deadline frame");

        (await node.Cache.GetAsync<string>(key, Ct)).Should().Be(LongValue);

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().Equal(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(LongValue));
    }

    [Fact]
    public async Task A_custom_proxy_reads_a_framed_value_through_its_own_Deserialize()
    {
        var proxy = new CountingCustomProxy();
        var node = await ClientClockNodeAsync(proxy);
        var (key, raw) = await KeyAsync(node);
        (await node.Cache.SetAsync(key, LongValue, Long, Ct)).Should().BeTrue();
        EntryFrame.LooksDeadline((byte[]?)await Db.StringGetAsync(raw)).Should().BeTrue("the value is read from a deadline frame");

        (await node.Cache.GetAsync<string>(key, Ct)).Should().Be(LongValue);

        proxy.Reads.Should().Be(1);
        proxy.LastRead.Should().Equal(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(LongValue));
    }

    // A node on the client clock stores a value in a deadline frame, and reads it with the proxy it is given.
    private Task<Node> ClientClockNodeAsync(ISerializerProxy<byte[]> proxy) =>
        NodeAsync(
            configure: o =>
            {
                o.EntryMetadataEnabled = true;
                o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                o.FrameClock = FrameClock.Client;
            },
            services: s => s.AddSingleton(proxy));

    private sealed class CountingJsonProxy : SystemJsonByteSerializerProxy
    {
        public int Reads { get; private set; }

        public byte[]? LastRead { get; private set; }

        public override T? Deserialize<T>(byte[]? value)
            where T : default
        {
            Reads++;
            LastRead = value;
            return base.Deserialize<T>(value);
        }
    }

    private sealed class CountingCustomProxy : ISerializerProxy<byte[]>
    {
        private readonly SystemJsonByteSerializerProxy _json = new();

        public int Reads { get; private set; }

        public byte[]? LastRead { get; private set; }

        public byte[]? Serialize(object? value) => _json.Serialize(value);

        public T? Deserialize<T>(byte[]? value)
        {
            Reads++;
            LastRead = value;
            return _json.Deserialize<T>(value);
        }

        public bool TryDeserialize<T>(string? value, out T? result) => _json.TryDeserialize(value, out result);

        public bool TryDeserialize<T>(object? value, out T? result) => _json.TryDeserialize(value, out result);
    }
}
