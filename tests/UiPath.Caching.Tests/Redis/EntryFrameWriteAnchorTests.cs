using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// The write anchor: the UTC clock and the timestamp move apart on the ManualTimeProvider, so a test sets UTC back or forward while monotonic time runs on.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed partial class EntryFrameWriteAnchorTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);

    public enum Call
    {
        Set,
        CachedNull,
        ManySet,
        TryAdd,
        TryAddOverTombstone,
        GeneratedStore,
        Result,
        TryFill,
        ManyFill,
        FencedFill,
        SetIfChangedAbsent,
        SetIfChangedHeld,
        StampedAbsent,
        StampedOverStamp,
    }

    public enum Form
    {
        GateClosedAfterDispatch,
        GateClosedBetweenAttempts,
        SkipFailSafe,
        ReservedByte,
    }

    public enum Ended
    {
        UtcPastTheInstant,
        MonotonicLifeEnded,
    }

    public enum Own
    {
        Positive,
        Zero,
        Negative,
        None,
        Never,
    }

    public static TheoryData<Call, int> StepBackCalls
    {
        get
        {
            var data = new TheoryData<Call, int>();
            foreach (var call in Enum.GetValues<Call>())
            {
                data.Add(call, 1);
            }

            data.Add(Call.Set, 2);
            data.Add(Call.FencedFill, 2);
            return data;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    // A send that counted the UTC clock alone would send 19 seconds plus the window.
    [Theory]
    [MemberData(nameof(StepBackCalls))]
    public async Task A_UTC_step_back_before_the_send_adds_no_life_to_the_TTL(Call call, int steps)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = call is Call.FencedFill or Call.TryAddOverTombstone ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        await PrepareAsync(node, call, key);
        var instant = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(1));
            for (var i = 0; i < steps; i++)
            {
                _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
            }

            return Task.CompletedTask;
        };

        var reported = await CallAsync(node, call, key, instant);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(instant.ToUnixTimeMilliseconds(), "the frame expiration is the caller's instant to the tick");
        ttl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(9) + Window).And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
        if (reported is { } expiration)
        {
            expiration.Should().Be(instant);
        }
    }

    [Theory]
    [InlineData(Form.GateClosedAfterDispatch, "set")]
    [InlineData(Form.GateClosedBetweenAttempts, "set")]
    [InlineData(Form.GateClosedAfterDispatch, "generated")]
    [InlineData(Form.SkipFailSafe, "generated")]
    [InlineData(Form.SkipFailSafe, "fenced")]
    [InlineData(Form.GateClosedAfterDispatch, "fenced")]
    [InlineData(Form.ReservedByte, "set")]
    public async Task A_UTC_step_forward_before_the_send_ends_the_plain_forms_at_the_UTC_deadline(Form form, string call)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = call == "fenced" ? TimeSpan.FromSeconds(1) : null, serializer: form == Form.ReservedByte ? new RawByteSerializerProxy() : null);
        var (id, key) = NewKey();
        var instant = Now + Life;
        Task StepForward()
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(1));
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(4));
            return Task.CompletedTask;
        }

        if (form == Form.GateClosedBetweenAttempts)
        {
            _rig.Pipelines.FailFirst = () =>
            {
                _rig.WriteGate.Close();
                return StepForward();
            };
        }
        else
        {
            _rig.Pipelines.BeforeWrite = StepForward;
        }

        if (form == Form.GateClosedAfterDispatch)
        {
            _rig.OnSerialize = () => _rig.WriteGate.Close();
        }

        switch (call)
        {
            case "set" when form == Form.ReservedByte:
                (await node.Cache.SetAsync<byte[]>(key, [0x0E, 7, 1], instant, Windowed, Ct)).Should().BeTrue();
                break;
            case "set":
                (await node.Cache.SetAsync(key, "v", instant, Windowed, Ct)).Should().BeTrue();
                break;
            default:
                await node.Cache.GetOrAddWithExpirationAsync(key, _ => Task.FromResult(new GeneratedValue<string>("v") { Expiration = instant, SkipFailSafe = form == Form.SkipFailSafe }), Windowed, Ct);
                break;
        }

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out _).Should().BeFalse("the stored bytes are plain");
        ttl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(5), "the plain forms end at the instant on the UTC clock that was set forward");
    }

    // A guard on one clock alone lets one of the two cases through.
    [Theory]
    [InlineData(Ended.UtcPastTheInstant, true, "set")]
    [InlineData(Ended.MonotonicLifeEnded, true, "set")]
    [InlineData(Ended.UtcPastTheInstant, false, "set")]
    [InlineData(Ended.MonotonicLifeEnded, false, "set")]
    [InlineData(Ended.MonotonicLifeEnded, true, "tryadd")]
    [InlineData(Ended.MonotonicLifeEnded, true, "generated")]
    [InlineData(Ended.UtcPastTheInstant, true, "generated")]
    [InlineData(Ended.MonotonicLifeEnded, true, "fill")]
    public async Task A_deadline_that_either_clock_ended_stores_nothing(Ended ended, bool windowed, string call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        if (call is "set")
        {
            (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        }

        var instant = Now + Life;
        if (!windowed)
        {
            _rig.OnSerialize = () => _rig.WriteGate.Close();
        }

        _rig.Pipelines.BeforeWrite = () =>
        {
            if (ended == Ended.UtcPastTheInstant)
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(1));
                _rig.Manual.StepUtc(TimeSpan.FromSeconds(20));
            }
            else
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(11));
                _rig.Manual.StepUtc(TimeSpan.FromSeconds(-11));
            }

            _rig.Log.Take();
            return Task.CompletedTask;
        };

        object answer = call switch
        {
            "set" => await node.Cache.SetAsync(key, "v", instant, Windowed, Ct),
            "tryadd" => await node.Cache.TryAddAsync(key, "v", instant, Windowed, Ct),
            "generated" => await node.Cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct),
            _ => (await node.Cache.TryFillAsync(key, "v", instant, Windowed, Ct)).Outcome,
        };

        _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET");
        switch (answer)
        {
            case bool stored:
                stored.Should().BeFalse();
                break;
            case CacheResult<string> result:
                result.Value.Should().Be("v");
                result.Expiration.Should().BeNull();
                break;
            default:
                answer.Should().Be(FillOutcome.Failed);
                break;
        }

        if (call is "set")
        {
            (await _rig.ReadRawAsync(id)).Bytes.Should().Equal("\"old\""u8.ToArray());
        }
    }

    // A deadline from a duration and a caller's instant keep the anchor of their origin.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Each_deadline_origin_keeps_its_own_anchor(bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        var (callerId, callerKey) = NewKey();
        var (policyId, policyKey) = NewKey();
        var (neverId, neverKey) = NewKey();
        var instant = Now + TimeSpan.FromSeconds(30);

        // A caller's instant: the anchor taken at entry, a generator that runs 20 seconds and a step back of 10 seconds during it.
        await node.Cache.GetOrAddAsync<string>(callerKey, _ => Advance(20, -10), instant, Windowed, Ct);

        // A policy duration: the anchor taken where it becomes an instant after the generator, so the step during the generator is not counted.
        await node.Cache.GetOrAddAsync<string>(policyKey, _ => Advance(20, -10), Windowed, Ct);

        // "Never": no anchor, plain bytes and no TTL.
        var never = await node.Cache.GetOrAddResultAsync<string>(neverKey, _ => Task.FromResult<string?>("v"), DateTimeOffset.MaxValue, Windowed, Ct);

        var (_, callerTtl) = await _rig.ReadRawAsync(callerId);
        callerTtl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(10) + Window).And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
        var (_, policyTtl) = await _rig.ReadRawAsync(policyId);
        policyTtl!.Value.Should().BeLessThanOrEqualTo(Life + Window).And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
        var (neverBytes, neverTtl) = await _rig.ReadRawAsync(neverId);
        neverBytes.Should().Equal("\"v\""u8.ToArray());
        neverTtl.Should().BeNull();
        never.Expiration.Should().BeNull();
    }

    // A second UTC reading after the validation would give the anchor 10 seconds more.
    [Theory]
    [InlineData(false, Own.Positive)]
    [InlineData(false, Own.Zero)]
    [InlineData(false, Own.Negative)]
    [InlineData(false, Own.None)]
    [InlineData(false, Own.Never)]
    [InlineData(true, Own.Positive)]
    [InlineData(true, Own.Zero)]
    [InlineData(true, Own.Negative)]
    [InlineData(true, Own.None)]
    [InlineData(true, Own.Never)]
    public async Task A_generators_instant_is_validated_and_anchored_from_one_UTC_reading(bool tombstone, Own own)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        List<char>? atSend = null;
        _rig.OnCommand = command =>
        {
            if (command == "SET" && atSend is null)
            {
                lock (_rig.Clock.Readings)
                {
                    atSend = [.. _rig.Clock.Readings];
                }
            }
        };

        var value = await node.Cache.GetOrAddWithExpirationAsync(
            key,
            _ =>
            {
                var now = Now;
                DateTimeOffset? instant = own switch
                {
                    Own.Positive => now + Life,
                    Own.Zero => now,
                    Own.Negative => now - TimeSpan.FromSeconds(1),
                    Own.Never => DateTimeOffset.MaxValue,
                    _ => null,
                };
                _rig.Clock.Reset();
                _rig.Clock.AfterUtc = _ => _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
                return Task.FromResult(new GeneratedValue<string>("v") { Expiration = instant });
            },
            Windowed,
            Ct);

        value.Should().Be("v");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        switch (own)
        {
            case Own.Positive or Own.None:
                ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window, "not 20 seconds plus the window");
                atSend.Should().NotBeNull();
                atSend!.Take(2).Should().Equal('T', 'U');
                atSend.Count(r => r == 'U').Should().Be(2, "the one reading that validates or makes the instant, then the send's own");
                break;
            case Own.Never:
                bytes.Should().Equal("\"v\""u8.ToArray());
                ttl.Should().BeNull();
                break;
            default:
                bytes.Should().BeNull("a zero or negative remainder stores nothing");
                break;
        }
    }

    [Fact]
    public async Task A_refresh_takes_no_anchor()
    {
        var node = await _rig.NodeAsync();
        var (_, key) = NewKey();
        (await node.Cache.SetAsync(key, "v", Life, null, Ct)).Should().BeTrue();
        _rig.Clock.Reset();

        await node.Cache.RefreshAsync<string>(key, Now + TimeSpan.FromMinutes(1), null, Ct);

        _rig.Clock.Timestamps.Should().Be(0, "a refresh carries its instant on the server's clock");
    }

    // The compare-and-set of a stamped write reads the gate and the anchor at the send of the command it picks, as often as the stamped add does.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stamped_compare_and_set_reads_the_gate_and_the_anchor_as_often_as_the_stamped_add(bool scripts)
    {
        var node = await _rig.NodeAsync(o => o.ReadScriptsEnabled = scripts);

        var added = await StampedReadingsAsync(node, overAStamp: false);
        var replaced = await StampedReadingsAsync(node, overAStamp: true);

        replaced.Should().Be(added);
    }

    private static (string Id, CacheKey Key) NewKey()
    {
        var id = Guid.NewGuid().ToString("N");
        return (id, $"{{a}}w:{id}");
    }

    private static async Task PrepareAsync(FrameWriteRig.Node node, Call call, CacheKey key)
    {
        switch (call)
        {
            case Call.TryAddOverTombstone:
                (await node.Cache.SetAsync(key, "old", Life, null, Ct)).Should().BeTrue();
                (await node.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
                break;
            case Call.SetIfChangedHeld or Call.StampedOverStamp:
                (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
                break;
        }
    }

    private static async Task<DateTimeOffset?> CallAsync(FrameWriteRig.Node node, Call call, CacheKey key, DateTimeOffset instant)
    {
        var results = node.Cache;
        switch (call)
        {
            case Call.Set:
                (await node.Cache.SetAsync(key, "v", instant, Windowed, Ct)).Should().BeTrue();
                return null;
            case Call.CachedNull:
                (await node.Cache.SetAsync<string>(key, null, instant, Windowed, Ct)).Should().BeTrue();
                return null;
            case Call.ManySet:
                (await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], instant, Windowed, Ct)).Should().BeTrue();
                return null;
            case Call.TryAdd or Call.TryAddOverTombstone:
                (await node.Cache.TryAddAsync(key, "v", instant, Windowed, Ct)).Should().BeTrue();
                return null;
            case Call.GeneratedStore or Call.FencedFill:
                (await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct)).Should().Be("v");
                return null;
            case Call.Result:
                return (await results.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct)).Expiration;
            case Call.TryFill:
                var fill = await node.Cache.TryFillAsync(key, "v", instant, Windowed, Ct);
                fill.Outcome.Should().Be(FillOutcome.Added);
                return fill.Expiration;
            case Call.ManyFill:
                var many = await ((IFillManyTier)node.Redis).TryFillManyAsync([new KeyValuePair<CacheKey, string?>(key, "v")], instant, Windowed, Ct);
                many[0].Outcome.Should().Be(FillOutcome.Added);
                return many[0].Expiration;
            case Call.SetIfChangedAbsent or Call.SetIfChangedHeld:
                var change = await node.Cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, instant, Windowed, Ct);
                change.Outcome.Should().Be(call == Call.SetIfChangedAbsent ? ChangeOutcome.Filled : ChangeOutcome.Replaced);
                return change.Expiration;
            default:
                var (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);
                (await node.Redis.WriteIfStampAsync(key, "v", instant, Windowed, stamp, Ct)).Should().Be(StampedWrite.Won);
                return null;
        }
    }

    private Task<string?> Advance(int seconds, int utcStep)
    {
        _rig.Manual.Advance(TimeSpan.FromSeconds(seconds));
        _rig.Manual.StepUtc(TimeSpan.FromSeconds(utcStep));
        return Task.FromResult<string?>("v");
    }

    private async Task<(int Holds, int Timestamps)> StampedReadingsAsync(FrameWriteRig.Node node, bool overAStamp)
    {
        CacheKey key = $"s:{Guid.NewGuid():N}";
        if (overAStamp)
        {
            (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        }

        var (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);
        (stamp is null).Should().Be(!overAStamp);
        var holds = 0;
        _rig.WriteGate.Holding = () =>
        {
            Interlocked.Increment(ref holds);
            return null;
        };
        _rig.Clock.Reset();

        (await node.Redis.WriteIfStampAsync(key, "v", Now + Life, Windowed, stamp, Ct)).Should().Be(StampedWrite.Won);

        var timestamps = _rig.Clock.Timestamps;
        _rig.WriteGate.Open();
        return (Volatile.Read(ref holds), timestamps);
    }

}
