using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Redis;

// The anchored read: the TTL counts from a timestamp taken before the send, and the judgment reads each clock once.
// Until a format has a window, a value read sends its GET first and reaches the anchored read on a frame with a window.
public sealed partial class EntryFrameReadIntegrationTests
{
    private static readonly Read[] AnchoredReads = [Read.Get, Read.BatchGet, Read.Probe, Read.Entry, Read.BatchEntry, Read.Layered, Read.LayeredBatch, Read.Snapshot, Read.Fill, Read.Change];

    public enum Bound
    {
        WriterTenSecondsAhead,
        WriterOneHourAhead,
        CutTtl,
    }

    public enum Stored
    {
        Plain,
        FrameWithoutWindow,
    }

    public static TheoryData<Read, Scripts, Bound> ValueReadsPastTheEnd => Cross3([Read.Get, Read.BatchGet, Read.Probe], [Scripts.Off, Scripts.On], Enum.GetValues<Bound>());

    public static TheoryData<Read, Scripts> LateReplyReads => Cross([Read.Entry, Read.BatchEntry, Read.Layered, Read.LayeredBatch, Read.Snapshot, Read.Fill, Read.Change], [Scripts.Off, Scripts.On]);

    public static TheoryData<Read, Scripts> AllAnchoredReads => Cross(AnchoredReads, [Scripts.Off, Scripts.On]);

    public static TheoryData<Read, Scripts, int> UtcStepsDuringRead => Cross3(AnchoredReads, [Scripts.Off, Scripts.On], [-10, 10, 0]);

    public static TheoryData<Read, Scripts, int> UtcStepsAlone => Cross3(AnchoredReads, [Scripts.Off, Scripts.On], [-10, 10]);

    public static TheoryData<Read, Scripts, Stored> PlainOnAnchoredReads => Cross3([Read.Get, Read.BatchGet, Read.Probe, Read.Entry, Read.BatchEntry], [Scripts.Off, Scripts.On], Enum.GetValues<Stored>());

    public static TheoryData<Read, Scripts> BothSidesReads => Cross([Read.Entry, Read.BatchEntry, Read.Result, Read.Layered, Read.LayeredBatch], [Scripts.Off, Scripts.On, Scripts.Refused]);

    // AnchorAtSend: a TTL added on receipt would keep the frame fresh one second after the hold.
    [Theory]
    [MemberData(nameof(ValueReadsPastTheEnd))]
    public async Task A_value_read_whose_reply_waits_past_the_logical_end_is_a_miss(Read read, Scripts scripts, Bound bound)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);

        await StoreOneSecondLeftAsync(node, raw, "A", bound);
        node.ClearLog();
        OnceAfterReply(node, () => _time.Advance(Hold));
        var held = await ReadAsync(node, read, key);

        await StoreOneSecondLeftAsync(node, raw, "A", bound);
        node.ClearLog();
        var prompt = await ReadAsync(node, read, key);
        var log = node.Log();

        held.Found.Should().BeFalse();
        held.Generated.Should().Be(read == Read.Probe, "the GetOrAdd runs its generator on the miss");
        prompt.Should().Be(new Answer(true, "A", null, false));
        log[0].Should().Be(read == Read.BatchGet ? "MGET" : "GET");
        var anchored = log.Skip(1).ToList();
        if (scripts == Scripts.On)
        {
            anchored.Should().ContainSingle().Which.Should().Match(c => IsScript(c));
        }
        else
        {
            anchored.Should().Equal("MULTI", read == Read.BatchGet ? "MGET" : "GET", "PTTL", "EXEC");
        }
    }

    [Fact]
    public async Task Each_attempt_of_a_value_read_counts_from_its_own_send()
    {
        var node = await NodeAsync(services: s => s.AddSingleton<IResiliencePipelineProvider>(new RetryOnceProvider()));
        var (key, raw) = await KeyAsync(node);

        // The TTL of the key runs on the server's clock, so it outlasts any run of the test; the attempt that fails takes longer still, on the test's clock.
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromMinutes(10));
        FailFirstAttemptAfter(node, TimeSpan.FromMinutes(20));

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A", "the second attempt sent again and answered at once");
    }

    [Fact]
    public async Task A_batch_value_read_counts_every_key_from_one_send()
    {
        var node = await NodeAsync();
        var (first, firstRaw) = await KeyAsync(node);
        var (second, secondRaw) = await KeyAsync(node);
        await StoreFrameAsync(node, firstRaw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        await StoreFrameAsync(node, secondRaw, "B", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        node.ClearLog();
        OnceAfterReply(node, () => _time.Advance(Hold));

        var values = await node.Cache.GetAsync<string>([first, second], null, Ct);

        values[0].Value.Should().BeNull("one second of life was left at the send");
        values[1].Value.Should().Be("B", "ten seconds were left at the send");
        node.Log().Count(c => c == "EXEC").Should().Be(fixture.IsCluster ? 2 : 1, "one transaction per slot group, in one round trip");
    }

    [Theory]
    [MemberData(nameof(ValueReadsPastTheEnd))]
    public async Task A_key_replaced_around_a_value_read_never_returns_a_value_past_its_end(Read read, Scripts scripts, Bound bound)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromSeconds(600));
        ReplaceAround(node, raw, bound, hold: true);
        var held = await ReadAsync(node, read, key);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromSeconds(600));
        ReplaceAround(node, raw, bound, hold: false);
        var prompt = await ReadAsync(node, read, key);

        held.Found.Should().BeFalse("B ended while its reply waited");
        prompt.Value.Should().Be("B");
    }

    [Theory]
    [MemberData(nameof(PlainOnAnchoredReads))]
    public async Task A_plain_value_whose_key_ended_before_the_reply_is_a_miss_on_an_anchored_read(Read read, Scripts scripts, Stored stored)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);

        await ReplaceBeforeAnchoredReadAsync(node, raw, stored, TimeSpan.FromSeconds(4));
        OnceAfterReply(node, () => _time.Advance(Hold));
        var held = await ReadAsync(node, read, key);

        await ReplaceBeforeAnchoredReadAsync(node, raw, stored, TimeSpan.FromSeconds(10));
        var sent = _time.GetUtcNow();
        OnceAfterReply(node, () => _time.Advance(Hold));
        var prompt = await ReadAsync(node, read, key);

        held.Found.Should().BeFalse();
        held.Generated.Should().Be(read == Read.Probe);
        prompt.Value.Should().Be("P");
        if (read is Read.Entry or Read.BatchEntry)
        {
            prompt.Expiration!.Value.Should().BeCloseTo(sent + TimeSpan.FromSeconds(10), Slack, "the entry counts from the send");
        }
    }

    [Theory]
    [InlineData(Read.Get)]
    [InlineData(Read.Entry)]
    [InlineData(Read.BatchEntry)]
    public async Task A_plain_value_without_a_TTL_is_a_hit_however_long_the_reply_waits(Read read)
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await ReplaceBeforeAnchoredReadAsync(node, raw, Stored.Plain, keyTtl: null);
        OnceAfterReply(node, () => _time.Advance(TimeSpan.FromHours(1)));

        var answer = await ReadAsync(node, read, key);

        answer.Value.Should().Be("P");
        if (read != Read.Get)
        {
            answer.Expiration.Should().Be(DateTimeOffset.MaxValue);
        }
    }

    [Theory]
    [InlineData(Stored.Plain)]
    [InlineData(Stored.FrameWithoutWindow)]
    public async Task A_plain_GET_under_a_format_without_a_window_returns_the_value_as_today(Stored stored)
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        var inner = node.Encode("P", null);
        await StoreAsync(raw, stored == Stored.Plain ? inner : EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null)), TimeSpan.FromSeconds(30));
        await node.Cache.GetAsync<string>(key, null, Ct);
        node.ClearLog();
        // The reader's clock is past the key's end: a GET holds no TTL to judge by, as on the base build (a known limit).
        _time.Advance(TimeSpan.FromHours(1));

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("P");
        node.Log().Should().Equal("GET");
    }

    [Theory]
    [MemberData(nameof(BothSidesReads))]
    public async Task A_value_replaced_on_both_sides_of_its_read_never_gets_another_values_life(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        var ahead = TimeSpan.FromHours(1);
        await StoreFrameAsync(node, raw, "A", ahead + TimeSpan.FromSeconds(600), keyTtl: TimeSpan.FromSeconds(660));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            await StoreFrameAsync(node, raw, "B", ahead + TimeSpan.FromSeconds(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        };
        node.Redis.AfterAnchoredRead = async () =>
        {
            node.Redis.AfterAnchoredRead = null;
            await StoreFrameAsync(node, raw, "C", ahead + TimeSpan.FromSeconds(600), keyTtl: TimeSpan.FromSeconds(660));
        };
        var before = _time.GetUtcNow();

        var answer = await ReadAsync(node, read, key);

        if (answer is { Found: true, Value: "B", Expiration: { } bExpiration })
        {
            bExpiration.Should().BeOnOrBefore(before + TimeSpan.FromSeconds(1));
        }

        if (answer is { Found: true, Value: "C", Expiration: { } cExpiration })
        {
            cExpiration.Should().BeOnOrBefore(before + TimeSpan.FromSeconds(600));
        }

        if (read is Read.Layered or Read.LayeredBatch)
        {
            _time.Advance(TimeSpan.FromSeconds(2));
            await StorePlainAsync(node, raw, "redis-now", Long);
            (await node.Layered.GetAsync<string>(key, null, Ct)).Should().NotBe("B", "no local copy of B outlives its one second");
        }
    }

    [Theory]
    [InlineData(Read.Get)]
    [InlineData(Read.BatchGet)]
    [InlineData(Read.Probe)]
    public async Task A_value_read_gives_a_value_and_no_deadline(Read read)
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        if (read != Read.Probe)
        {
            (await ReadAsync(node, read, key)).Should().Be(new Answer(true, "A", null, false));
            return;
        }

        // A result call joins the probe's run while its judged read is in flight; the run ends with no expiration, and the call reads none.
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            entered.TrySetResult();
            await release.Task;
        };
        var probe = ProbeAsync(node.Cache, key);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        var joined = node.Cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("generated"), Long, null, Ct).AsTask();
        node.ClearLog();
        release.SetResult();

        (await probe).Should().Be(new Answer(true, "A", null, false));
        var result = await joined;
        result.Should().Be(new CacheResult<string>("A", null, false));
        node.Log().Should().Equal(["MULTI", "GET", "PTTL", "EXEC"], "the probe's judged read, and nothing from the joined call");
    }

    [Theory]
    [InlineData(RedisReadFrom.Master, Scripts.Off)]
    [InlineData(RedisReadFrom.Replica, Scripts.Off)]
    [InlineData(RedisReadFrom.Master, Scripts.On)]
    public async Task A_value_read_of_a_windowed_frame_is_one_transaction_on_the_master(RedisReadFrom readFrom, Scripts scripts)
    {
        var node = await NodeAsync(scripts, o => o.ReadFrom = readFrom);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        await node.Cache.GetAsync<string>(key, null, Ct);
        node.ClearLog();

        (await node.Cache.GetAsync<string>(key, null, Ct)).Should().Be("A");

        var log = node.RawLog();
        log[0].Command.Should().Be("GET");
        var anchored = log.Skip(1).ToList();
        if (scripts == Scripts.On)
        {
            anchored.Should().ContainSingle().Which.Command.Should().Match(c => IsScript(c));
            return;
        }

        anchored.Select(c => c.Command).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
        anchored.Skip(1).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster, "MULTI takes no flags; its commands and EXEC demand the master");
    }

    [Theory]
    [InlineData(Read.BatchGet)]
    [InlineData(Read.BatchEntry)]
    public async Task A_batch_value_read_sends_one_transaction_per_slot_group(Read read)
    {
        var node = await NodeAsync();
        var tag = Guid.NewGuid().ToString("N");
        var (a, aRaw) = await KeyAsync(node, tag);
        var (b, bRaw) = await KeyAsync(node, tag);
        var (c, cRaw) = await KeyAsync(node);
        foreach (var raw in new[] { aRaw, bRaw, cRaw })
        {
            await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        }

        node.ClearLog();
        var found = read == Read.BatchGet
            ? (await node.Cache.GetAsync<string>([a, b, c], null, Ct)).Count(p => p.Value == "A")
            : (await node.Cache.GetCacheEntriesAsync<string>([a, b, c], null, Ct)).Count(p => p.Value.Value == "A");
        var log = node.Log();

        found.Should().Be(3);
        var groups = fixture.IsCluster ? 2 : 1;
        log.Count(x => x == "MULTI").Should().Be(groups);
        log.Count(x => x == "EXEC").Should().Be(groups);
        log.Count(x => x == "GET").Should().Be(0, "a group sends one MGET, never a GET per key");
        log.Count(x => x == "PTTL").Should().Be(read == Read.BatchGet ? 3 : 6, "the transactions read one PTTL per key, after the pair of the entry read");
    }

    [Theory]
    [InlineData(Read.BatchGet)]
    [InlineData(Read.BatchEntry)]
    public async Task A_failed_frame_reread_keeps_a_plain_hit_in_the_same_slot(Read read)
    {
        var node = await NodeAsync();
        var tag = Guid.NewGuid().ToString("N");
        var (framed, framedRaw) = await KeyAsync(node, tag);
        var (plain, plainRaw) = await KeyAsync(node, tag);
        await StoreFrameAsync(node, framedRaw, "F", TimeSpan.FromMinutes(1));
        await StorePlainAsync(node, plainRaw, "P", Long);
        node.Redis.AfterAnchoredRead = () => throw new TimeoutException("injected");

        string?[] values = read == Read.BatchGet
            ? [.. (await node.Cache.GetAsync<string>([framed, plain], null, Ct)).Select(p => p.Value)]
            : [.. (await node.Cache.GetCacheEntriesAsync<string>([framed, plain], null, Ct)).Select(p => p.Value.Value)];

        values.Should().Equal(null, "P");
    }

    [Theory]
    [InlineData("multi-denied")]
    [InlineData("timeout")]
    public async Task A_failed_read_transaction_fails_the_value_read_and_sends_no_other_read(string failure)
    {
        var node = failure == "multi-denied" ? await NodeAsync(user: _ => "-multi") : await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        if (failure == "timeout")
        {
            node.Redis.AfterAnchoredRead = () => throw new TimeoutException("injected");
        }

        node.ClearLog();
        var value = await node.Cache.GetAsync<string>(key, null, Ct);
        var log = node.Log();

        value.Should().BeNull("a read that fails is a miss");
        log.Count(c => c == "GET").Should().BeLessThanOrEqualTo(2, "the first GET and at most the one inside the transaction");
        log.SkipWhile(c => c != "MULTI").Skip(1).SkipWhile(c => c != "EXEC").Skip(1).Should().BeEmpty("nothing is read after the transaction");
    }

    [Fact]
    public async Task A_refused_read_script_falls_back_to_the_transaction()
    {
        var node = await NodeAsync(Scripts.Refused);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        node.ClearLog();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(-1), keyTtl: Window);
        var expired = await node.Cache.GetAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
        expired.Should().BeNull();
        node.Log().Should().Contain("MULTI");
    }

    [Theory]
    [InlineData(Read.Entry)]
    [InlineData(Read.BatchEntry)]
    public async Task Without_read_scripts_every_deadline_of_a_windowed_frame_comes_from_a_transaction(Read read)
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        await ReadAsync(node, read, key);
        node.ClearLog();

        var answer = await ReadAsync(node, read, key);
        var log = node.RawLog();

        answer.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
        var get = read == Read.Entry ? "GET" : "MGET";
        log.Select(c => c.Command).Should().Equal(get, "PTTL", "MULTI", get, "PTTL", "EXEC");
        log.Skip(3).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster, "MULTI takes no flags; its commands and EXEC demand the master");
    }

    [Theory]
    [InlineData(Read.Entry)]
    [InlineData(Read.BatchEntry)]
    public async Task A_fresh_frame_met_by_the_plain_pair_is_read_again_before_it_is_accepted(Read read)
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        await ReadAsync(node, read, key);
        node.ClearLog();

        (await ReadAsync(node, read, key)).Value.Should().Be("A");

        var get = read == Read.Entry ? "GET" : "MGET";
        node.Log().Should().Equal(get, "PTTL", "MULTI", get, "PTTL", "EXEC");
    }

    // The reply waits 5 seconds. A TTL of 61 seconds leaves 56 at the judgment, inside the window.
    [Theory]
    [MemberData(nameof(LateReplyReads))]
    public async Task A_reply_that_is_processed_late_never_extends_a_windowed_frame(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () => _time.Advance(Hold));
        var ended = await ReadAsync(node, read, key);

        ended.Found.Should().BeFalse();
        if (read is Read.Layered or Read.LayeredBatch)
        {
            (await HoldsLocalCopyAsync(node, key, raw)).Should().BeFalse();
        }

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        var sent = _time.GetUtcNow();
        OnceAfterReply(node, () => _time.Advance(Hold));
        var alive = await ReadAsync(node, read, key);

        alive.Value.Should().Be("A");
        if (alive.Expiration is { } expiration)
        {
            expiration.Should().BeCloseTo(sent + TimeSpan.FromSeconds(10), Slack, "it counts from the send, never from the reply");
        }

        if (read is Read.Layered or Read.LayeredBatch)
        {
            _time.Advance(TimeSpan.FromSeconds(6));
            (await HoldsLocalCopyAsync(node, key, raw)).Should().BeFalse("the local copy ended 10 seconds after the send");
        }
    }

    [Theory]
    [InlineData("entry-script")]
    [InlineData("batch-entry-script")]
    [InlineData("snapshot")]
    [InlineData("fill-winner")]
    [InlineData("fenced-winner")]
    [InlineData("fill-script")]
    [InlineData("change-snapshot")]
    public async Task A_late_read_never_accepts_a_windowed_frame(string path)
    {
        var scripts = path is "entry-script" or "batch-entry-script" or "fill-script" ? Scripts.On : Scripts.Off;
        var node = await NodeAsync(scripts, o => o.RemoveTombstone = path == "fenced-winner" ? TimeSpan.FromSeconds(30) : null);
        var read = path switch
        {
            "entry-script" => Read.Entry,
            "batch-entry-script" => Read.BatchEntry,
            "snapshot" => Read.Snapshot,
            "change-snapshot" => Read.Change,
            _ => Read.Fill,
        };
        var (key, raw) = await KeyAsync(node);

        await StorePlainAsync(node, raw, "A", TimeSpan.FromHours(1));
        node.ClearLog();
        var plain = await ReadAsync(node, read, key);
        var plainLog = node.Log();

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        node.ClearLog();
        var fresh = await ReadAsync(node, read, key);
        var freshLog = node.Log();

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(-1), keyTtl: TimeSpan.FromHours(1));
        node.ClearLog();
        var expired = await ReadAsync(node, read, key);
        var expiredLog = node.Log();

        plain.Value.Should().Be("A");
        plain.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddHours(1), Slack);
        fresh.Value.Should().Be("A");
        fresh.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack, "the deadline is the anchored read's");
        expired.Found.Should().BeFalse();
        var anchored = scripts == Scripts.On ? (Func<string, bool>)IsScript : c => c == "MULTI";
        freshLog.Count(anchored).Should().Be(plainLog.Count(anchored) + 1, "a fresh frame is read again through the anchored read");
        if (read != Read.Change)
        {
            // A fill over an expired frame replaces it by compare-and-set, which is one more transaction where scripts are off.
            var replaced = read == Read.Fill && scripts == Scripts.Off ? 1 : 0;
            expiredLog.Count(anchored).Should().Be(plainLog.Count(anchored) + replaced, "an expired frame is a miss on the first answer");
        }
    }

    [Fact]
    public async Task Each_attempt_counts_from_its_own_send()
    {
        var node = await NodeAsync(services: s => s.AddSingleton<IResiliencePipelineProvider>(new RetryOnceProvider()));
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        FailFirstAttemptAfter(node, TimeSpan.FromSeconds(3));

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);

        entry.Value.Should().Be("A");
        entry.Expiration.Should().BeCloseTo(_time.GetUtcNow().AddSeconds(10), TimeSpan.FromSeconds(1), "the deadline counts from the second send");
    }

    [Fact]
    public async Task A_batch_counts_every_key_from_one_send()
    {
        var node = await NodeAsync();
        var (first, firstRaw) = await KeyAsync(node);
        var (second, secondRaw) = await KeyAsync(node);
        await StoreFrameAsync(node, firstRaw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        await StoreFrameAsync(node, secondRaw, "B", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(20));
        var sent = _time.GetUtcNow();
        OnceAfterReply(node, () => _time.Advance(Hold));

        var entries = await node.Cache.GetCacheEntriesAsync<string>([first, second], null, Ct);

        entries[0].Value.Expiration.Should().BeCloseTo(sent + TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(1));
        entries[1].Value.Expiration.Should().BeCloseTo(sent + TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(1));
    }

    // AnchorMono: an anchor on the UTC clock gives back the 10 seconds of the step.
    [Theory]
    [MemberData(nameof(UtcStepsDuringRead))]
    public async Task A_step_of_the_UTC_clock_during_a_read_never_extends_a_windowed_frame(Read read, Scripts scripts, int stepSeconds)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        var step = TimeSpan.FromSeconds(stepSeconds);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () =>
        {
            _time.Advance(Hold);
            _time.StepUtc(step);
        });
        var ended = await ReadAsync(node, read, key);

        ended.Found.Should().BeFalse();
        ended.Generated.Should().Be(read is Read.Probe or Read.Change or Read.Fill, "the generator, the change and the fill each store over the frame that ended");
        if (read is Read.Layered or Read.LayeredBatch)
        {
            (await HoldsLocalCopyAsync(node, key, raw)).Should().BeFalse();
        }

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        DateTimeOffset judged = default;
        OnceAfterReply(node, () =>
        {
            _time.Advance(Hold);
            _time.StepUtc(step);
            judged = _time.GetUtcNow();
        });
        var alive = await ReadAsync(node, read, key);

        alive.Value.Should().Be("A");
        if (alive.Expiration is { } expiration)
        {
            expiration.Should().BeCloseTo(judged + TimeSpan.FromSeconds(5), Slack);
        }
    }

    [Theory]
    [MemberData(nameof(AllAnchoredReads))]
    public async Task Time_on_the_monotonic_clock_alone_ends_a_windowed_frame(Read read, Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () =>
        {
            _time.Advance(Hold);
            _time.StepUtc(-Hold);
        });

        (await ReadAsync(node, read, key)).Found.Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(UtcStepsAlone))]
    public async Task A_step_of_the_UTC_clock_alone_takes_no_life_off_the_key(Read read, Scripts scripts, int stepSeconds)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        DateTimeOffset judged = default;
        OnceAfterReply(node, () =>
        {
            _time.StepUtc(TimeSpan.FromSeconds(stepSeconds));
            judged = _time.GetUtcNow();
        });

        var answer = await ReadAsync(node, read, key);

        answer.Value.Should().Be("A");
        if (answer.Expiration is { } expiration)
        {
            expiration.Should().BeCloseTo(judged + TimeSpan.FromSeconds(1), Slack);
        }
    }

    [Theory]
    [MemberData(nameof(PlainOnAnchoredReads))]
    public async Task A_plain_value_on_an_anchored_read_ignores_a_step_of_the_UTC_clock(Read read, Scripts scripts, Stored stored)
    {
        foreach (var step in new[] { TimeSpan.FromSeconds(-10), TimeSpan.FromSeconds(10) })
        {
            var node = await NodeAsync(scripts);
            var (key, raw) = await KeyAsync(node);

            await ReplaceBeforeAnchoredReadAsync(node, raw, stored, TimeSpan.FromSeconds(4));
            OnceAfterReply(node, () =>
            {
                _time.Advance(Hold);
                _time.StepUtc(step);
            });
            (await ReadAsync(node, read, key)).Found.Should().BeFalse($"step {step}");

            await ReplaceBeforeAnchoredReadAsync(node, raw, stored, TimeSpan.FromSeconds(10));
            DateTimeOffset judged = default;
            OnceAfterReply(node, () =>
            {
                _time.Advance(Hold);
                _time.StepUtc(step);
                judged = _time.GetUtcNow();
            });
            var alive = await ReadAsync(node, read, key);

            alive.Value.Should().Be("P", $"step {step}");
            if (alive.Expiration is { } expiration)
            {
                expiration.Should().BeCloseTo(judged + TimeSpan.FromSeconds(5), Slack);
            }
        }
    }

    [Fact]
    public async Task On_a_server_before_Redis_7_the_transaction_judges_frames()
    {
        Assert.SkipWhen(fixture.Enabled && fixture.ServerVersion.Major >= 7, "This server runs read scripts; the Redis 6 entry of the compat matrix runs this test.");
        var node = await NodeAsync(Scripts.Off, o => o.ReadScriptsEnabled = true);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        node.ClearLog();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, null, Ct);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window - TimeSpan.FromSeconds(1));
        var ended = await node.Cache.GetAsync<string>(key, null, Ct);

        entry.Expiration.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack);
        ended.Should().BeNull();
        var log = node.Log();
        log.Should().Contain("MULTI");
        log.Should().NotContain(c => IsScript(c));
    }

    private static TheoryData<Read, Scripts, T> Cross3<T>(Read[] reads, Scripts[] scripts, T[] values)
    {
        var data = new TheoryData<Read, Scripts, T>();
        foreach (var read in reads)
        {
            foreach (var mode in scripts)
            {
                foreach (var value in values)
                {
                    data.Add(read, mode, value);
                }
            }
        }

        return data;
    }

    /// <summary>A frame with a window and one second of logical life, which its frame expiration does not bound.</summary>
    private async Task StoreOneSecondLeftAsync(Node node, RedisKey raw, string value, Bound bound)
    {
        var ttl = Window + TimeSpan.FromSeconds(1);
        switch (bound)
        {
            case Bound.WriterTenSecondsAhead:
                await StoreFrameAsync(node, raw, value, TimeSpan.FromSeconds(11), keyTtl: ttl);
                break;
            case Bound.WriterOneHourAhead:
                await StoreFrameAsync(node, raw, value, TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1), keyTtl: ttl);
                break;
            default:
                await StoreFrameAsync(node, raw, value, TimeSpan.FromHours(1));
                (await Db.KeyExpireAsync(raw, ttl)).Should().BeTrue();
                break;
        }
    }

    /// <summary>B with one second of life lands before the anchored read; C with 660 seconds lands when its reply is in, after the hold.</summary>
    private void ReplaceAround(Node node, RedisKey raw, Bound bound, bool hold)
    {
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            switch (bound)
            {
                case Bound.WriterTenSecondsAhead:
                    // Equal clocks: B ends by its frame expiration.
                    await StoreFrameAsync(node, raw, "B", TimeSpan.FromSeconds(1));
                    break;
                case Bound.WriterOneHourAhead:
                    await StoreFrameAsync(node, raw, "B", TimeSpan.FromHours(1) + TimeSpan.FromSeconds(1), keyTtl: Window + TimeSpan.FromSeconds(1));
                    break;
                default:
                    await StoreFrameAsync(node, raw, "B", TimeSpan.FromHours(1));
                    (await Db.KeyExpireAsync(raw, Window + TimeSpan.FromSeconds(1))).Should().BeTrue();
                    break;
            }
        };
        node.Redis.AfterAnchoredRead = async () =>
        {
            node.Redis.AfterAnchoredRead = null;
            if (hold)
            {
                _time.Advance(Hold);
            }

            await StoreFrameAsync(node, raw, "C", TimeSpan.FromSeconds(600));
        };
    }

    /// <summary>A fresh frame with a window sends the read to the anchored read, and the value it then finds is P: plain, or a frame without a window.</summary>
    private async Task ReplaceBeforeAnchoredReadAsync(Node node, RedisKey raw, Stored stored, TimeSpan? keyTtl)
    {
        await StoreFrameAsync(node, raw, "W", TimeSpan.FromHours(1));
        var inner = node.Encode("P", null);
        var bytes = stored == Stored.Plain ? inner : EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            await StoreAsync(raw, bytes, keyTtl);
        };
    }

    private void FailFirstAttemptAfter(Node node, TimeSpan elapsed)
    {
        node.Redis.AfterAnchoredRead = () =>
        {
            node.Redis.AfterAnchoredRead = null;
            _time.Advance(elapsed);
            throw new InjectedFault();
        };
    }
}
