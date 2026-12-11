using System.Buffers.Binary;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Redis counts a TTL on real time while the writer counts on its ManualTimeProvider, so a live key needs PTTL above its window and at most the lifetime written.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryFrameWriteIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private const int SmallValue = 200;

    // Past the 16 KB a payload is copied out at, so it keeps the rented array.
    private const int RentedValue = 40_000;

    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(1);
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed(distributed: Life);
    private static readonly byte[] JsonV = "\"v\""u8.ToArray();
    private static readonly byte[] Reserved = [0x0E, 0x07, 1, 2];

    private readonly FrameWriteRig _rig = new(fixture);

    public enum Call
    {
        Set,
        TryAdd,
        TryFill,
        SetIfChanged,
        ManySet,
    }

    public enum Generated
    {
        GetOrAdd,
        WithExpiration,
        Result,
    }

    public enum InstantCall
    {
        Set,
        ManySet,
        TryAdd,
        TryAddOverTombstone,
        GetOrAdd,
        GetOrAddFenced,
        Result,
        ResultFenced,
        BatchGetOrAdd,
        BatchGetOrAddFenced,
    }

    public enum Own
    {
        Ahead,
        Passed,
        None,
        Never,
    }

    public enum Closing
    {
        Set,
        CachedNull,
        TryAdd,
        GeneratedStore,
        Fill,
        StampedAbsent,
    }

    public enum Between
    {
        Set,
        ManySet,
        Fill,
        ManyFill,
    }

    public enum Refused
    {
        StampedOverStamp,
        SetIfChanged,
        TryAddOverTombstone,
    }

    public enum Fill
    {
        GetOrAdd,
        Result,
        Joined,
    }

    public enum Fenced7
    {
        Future,
        ExpiryDuringGeneration,
        ExpiryDuringSerialization,
        Retry,
        Repair,
        GateFallback,
        Never,
    }

    public enum Plain
    {
        SkipFailSafe,
        GateInGenerator,
        GateBetweenAttempts,
        ReservedByte,
    }

    public enum ClientWrite
    {
        Set,
        GetOrAddMiss,
        TryAdd,
        ManySet,
        FencedGetOrAddFill,
        Stamped,
        Replace,
    }

    public enum Roomy
    {
        Set,
        TryAdd,
        ManySet,
        GetOrAddMiss,
        TryFill,
        SetIfChanged,
        FillMany,
        Stamped,
        Replace,
        Validated,
    }

    /// <summary>Every write on a value that fits its own array, and the four everyday writes on one that keeps the rented array.</summary>
    public static TheoryData<Roomy, bool, int> RoomyWrites
    {
        get
        {
            var data = new TheoryData<Roomy, bool, int>();
            foreach (var call in Enum.GetValues<Roomy>())
            {
                foreach (var windowed in (bool[])[false, true])
                {
                    data.Add(call, windowed, SmallValue);
                    if (call is Roomy.Set or Roomy.TryAdd or Roomy.ManySet or Roomy.GetOrAddMiss)
                    {
                        data.Add(call, windowed, RentedValue);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<Fill, Fenced7> FencedFills
    {
        get
        {
            var data = new TheoryData<Fill, Fenced7>();
            foreach (var fill in Enum.GetValues<Fill>())
            {
                foreach (var case7 in Enum.GetValues<Fenced7>())
                {
                    data.Add(fill, case7);
                }
            }

            return data;
        }
    }

    public static TheoryData<Plain, bool> PlainForms
    {
        get
        {
            var data = new TheoryData<Plain, bool>();
            foreach (var form in Enum.GetValues<Plain>())
            {
                data.Add(form, false);
                data.Add(form, true);
            }

            return data;
        }
    }

    public static TheoryData<InstantCall> InstantCalls => [.. Enum.GetValues<InstantCall>()];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task A_write_under_the_policy_stores_a_frame_with_ttl_of_lifetime_plus_window()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;

        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes![..2].Should().Equal(0x0E, 0x01);
        var frame = Frame(bytes);
        frame.Window.Should().Be(Window);
        Ms(frame.Expiration).Should().Be(Ms(at + Life));
        frame.Inner.ToArray().Should().Equal(JsonV);
        AssertTtl(ttl, Life, Window);
    }

    [Theory]
    [InlineData(Call.Set)]
    [InlineData(Call.TryAdd)]
    [InlineData(Call.TryFill)]
    [InlineData(Call.SetIfChanged)]
    [InlineData(Call.ManySet)]
    public async Task SetAsync_TryAddAsync_TryFillAsync_SetIfChangedAsync_and_a_many_key_set_all_frame(Call call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;

        var stored = call switch
        {
            Call.Set => await node.Cache.SetAsync(key, "v", Life, Windowed, Ct),
            Call.TryAdd => await node.Cache.TryAddAsync(key, "v", Life, Windowed, Ct),
            Call.TryFill => (await node.Cache.TryFillAsync(key, "v", Life, Windowed, Ct)).Outcome == FillOutcome.Added,
            Call.SetIfChanged => (await node.Cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, Life, Windowed, Ct)).Outcome == ChangeOutcome.Filled,
            _ => await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], Life, Windowed, Ct),
        };

        stored.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        var frame = Frame(bytes);
        Ms(frame.Expiration).Should().Be(Ms(at + Life));
        frame.Inner.ToArray().Should().Equal(JsonV);
        AssertTtl(ttl, Life, Window);
    }

    [Fact]
    public async Task An_anchored_entry_read_carries_the_observed_bounds()
    {
        var node = await _rig.NodeAsync();
        var (_, key) = NewKey();
        (await node.Cache.SetAsync(key, "v", TimeSpan.FromMinutes(1), Windowed, Ct)).Should().BeTrue();

        var entry = await node.Cache.GetCacheEntryAsync<string>(key, Windowed, Ct);

        entry.Value.Should().Be("v");
        entry.Should().BeAssignableTo<ObservedEntry>();
    }

    [Fact]
    public async Task An_anchored_unchanged_answer_does_not_keep_a_copy_of_a_windowed_frame()
    {
        var node = await _rig.NodeAsync();
        var layered = node.LayeredOver(node.Cache, "layered");
        var (_, key) = NewKey();
        var lifetime = TimeSpan.FromMinutes(1);
        (await node.Cache.SetAsync(key, "v1", lifetime, Windowed, Ct)).Should().BeTrue();

        var unchanged = await layered.SetIfChangedAsync(key, "v1", StringComparer.Ordinal, lifetime, Windowed, Ct);
        unchanged.Outcome.Should().Be(ChangeOutcome.Unchanged);

        (await node.Cache.SetAsync(key, "v2", lifetime, Windowed, Ct)).Should().BeTrue();
        (await layered.GetAsync<string>(key, Windowed, Ct)).Should().Be("v2");
    }

    [Fact]
    public async Task A_batch_fill_frames_each_value()
    {
        var node = await _rig.NodeAsync();
        var (a, keyA) = NewKey("t");
        var (b, keyB) = NewKey("t");
        var deadline = Now + Life;

        var filled = await ((IFillManyTier)node.Redis).TryFillManyAsync([new(keyA, "v"), new KeyValuePair<CacheKey, string?>(keyB, "v")], deadline, Windowed, Ct);

        filled.Should().OnlyContain(f => f.Outcome == FillOutcome.Added);
        foreach (var id in new[] { a, b })
        {
            var (bytes, ttl) = await _rig.ReadRawAsync(id);
            Ms(Frame(bytes).Expiration).Should().Be(Ms(deadline));
            AssertTtl(ttl, Life, Window);
        }
    }

    [Fact]
    public async Task A_generated_store_on_the_layered_cache_frames_the_value()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), Life, Windowed, Ct)).Should().Be("v");

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Frame(bytes).Inner.ToArray().Should().Equal(JsonV);
        AssertTtl(ttl, Life, Window);
    }

    [Theory]
    [InlineData(Generated.GetOrAdd)]
    [InlineData(Generated.WithExpiration)]
    [InlineData(Generated.Result)]
    public async Task A_generated_store_on_the_Redis_only_provider_frames_the_value(Generated call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;

        await GenerateAsync(node, call, key);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(at + Life));
        AssertTtl(ttl, Life, Window);
    }

    [Theory]
    [InlineData(Generated.GetOrAdd)]
    [InlineData(Generated.WithExpiration)]
    [InlineData(Generated.Result)]
    public async Task A_fenced_generated_fill_frames_the_value(Generated call)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(1));
        var (id, key) = NewKey();
        var at = Now;

        await GenerateAsync(node, call, key);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(at + Life));
        AssertTtl(ttl, Life, Window);
    }

    // A run that worked out its deadline after the reply would report one 5 seconds later than its frame.
    [Theory]
    [InlineData(Generated.Result)]
    [InlineData(Generated.GetOrAdd)]
    [InlineData(Generated.WithExpiration)]
    public async Task A_generated_store_reports_the_frame_expiration_however_late_the_write_reply_is(Generated joined)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;
        _rig.Pipelines.AfterWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(5));
            return Task.CompletedTask;
        };

        var result = await JoinedResultAsync(node, joined, key);

        result.Expiration.Should().Be(at + Life, "the store took its instant before the send");
        var (bytes, _) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(result.Expiration!.Value));
        var entry = await node.Cache.GetCacheEntryAsync<string>(key, Windowed, Ct);
        Ms(entry.Expiration).Should().Be(Ms(result.Expiration.Value));
    }

    [Theory]
    [InlineData(false, Generated.Result)]
    [InlineData(false, Generated.GetOrAdd)]
    [InlineData(true, Generated.Result)]
    public async Task A_generated_store_without_a_frame_reports_what_it_reports_today(bool metadata, Generated joined)
    {
        var node = await _rig.NodeAsync(metadata: metadata);
        var (id, key) = NewKey();
        var policy = metadata ? new CachePolicy { DistributedExpiration = Life } : Windowed;
        _rig.Pipelines.AfterWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(5));
            return Task.CompletedTask;
        };

        var result = await JoinedResultAsync(node, joined, key, policy);

        result.Expiration.Should().Be(Now + Life, "today's run counts the lifetime from after the reply");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    // An instant rebuilt from a duration after the gap would end 20 seconds late.
    [Theory]
    [InlineData(false, Own.Ahead)]
    [InlineData(false, Own.Passed)]
    [InlineData(false, Own.None)]
    [InlineData(false, Own.Never)]
    [InlineData(true, Own.Ahead)]
    [InlineData(true, Own.Passed)]
    [InlineData(true, Own.None)]
    [InlineData(true, Own.Never)]
    public async Task A_generators_own_expiration_is_the_frame_expiration_and_the_reported_one(bool tombstone, Own own)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        var instant = own switch
        {
            Own.Ahead => Now + TimeSpan.FromSeconds(30),
            Own.Passed => Now - TimeSpan.FromSeconds(1),
            Own.Never => DateTimeOffset.MaxValue,
            _ => (DateTimeOffset?)null,
        };
        if (own == Own.Ahead)
        {
            _rig.Pipelines.BeforeWrite = () =>
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(20));
                return Task.CompletedTask;
            };
        }

        var captured = Now;
        _rig.Log.Take();

        var result = await JoinedResultAsync(node, Generated.WithExpiration, key, Windowed, instant);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        switch (own)
        {
            case Own.Ahead:
                Ms(Frame(bytes).Expiration).Should().Be(Ms(instant!.Value));
                result.Expiration.Should().Be(instant);
                ttl.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(10) + Window + Slack);
                break;
            case Own.Passed:
                _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET").And.NotContain("EVAL");
                result.Value.Should().Be("v");
                result.Expiration.Should().BeNull();
                break;
            case Own.None:
                Ms(Frame(bytes).Expiration).Should().Be(Ms(captured + Life));
                result.Expiration.Should().Be(captured + Life);
                break;
            default:
                bytes.Should().Equal(JsonV);
                ttl.Should().BeNull();
                result.Expiration.Should().BeNull();
                break;
        }
    }

    // A duration taken at entry and counted again at the send gives a frame that ends 3 seconds late.
    [Theory]
    [MemberData(nameof(InstantCalls))]
    public async Task A_callers_instant_is_the_frame_expiration(InstantCall call)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = Fenced(call) ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        var instant = Now + Life;

        var (stored, reported) = await WithInstantAsync(node, call, key, id, instant, seed: false, () => _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(3));
            return Task.CompletedTask;
        });

        stored.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(instant));
        AssertTtl(ttl, TimeSpan.FromSeconds(7), Window);
        if (reported is { } expiration)
        {
            expiration.Should().Be(instant);
        }
    }

    // A window that kept a write alive would send once the instant has passed.
    [Theory]
    [MemberData(nameof(InstantCalls))]
    public async Task A_store_whose_instant_passed_before_the_send_stores_nothing(InstantCall call)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = Fenced(call) ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        var instant = Now + Life;

        var (stored, reported) = await WithInstantAsync(node, call, key, id, instant, seed: true, () => _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(20));
            _rig.Log.Take();
            return Task.CompletedTask;
        });

        _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET").And.NotContain("EVAL");
        stored.Should().BeFalse();
        reported.Should().BeNull();
        var (bytes, _) = await _rig.ReadRawAsync(id);
        if (call is InstantCall.Set or InstantCall.ManySet)
        {
            bytes.Should().Equal("\"old\""u8.ToArray(), "the value that was in the key stays");
        }
    }

    [Fact]
    public async Task A_callers_instant_of_MaxValue_stores_plain_bytes_without_a_TTL()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", DateTimeOffset.MaxValue, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        ttl.Should().BeNull();
    }

    [Fact]
    public async Task A_duration_still_counts_from_the_store()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var at = Now;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(3));
            return Task.CompletedTask;
        };

        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(at + Life));
        AssertTtl(ttl, Life, Window);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Without_the_option_or_with_the_gate_closed_a_callers_instant_is_a_duration_as_today(bool gateClosed)
    {
        var node = await _rig.NodeAsync(metadata: gateClosed);
        if (gateClosed)
        {
            _rig.WriteGate.Close();
        }

        var (id, key) = NewKey();
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(3));
            return Task.CompletedTask;
        };

        (await node.Cache.SetAsync(key, "v", Now + Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life, because: "the entry turned the instant into a duration, which the SET counts from its send");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_default_policy_and_a_call_site_policy_both_frame(bool callSite)
    {
        var node = await _rig.NodeAsync(defaultPolicy: callSite ? null : Windowed);
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", Life, callSite ? Windowed : null, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Frame(bytes).Window.Should().Be(Window);
        AssertTtl(ttl, Life, Window);
    }

    [Fact]
    public async Task A_cached_null_is_framed_with_an_empty_inner_value()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync<string>(key, null, Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Frame(bytes).Inner.IsEmpty.Should().BeTrue();
        AssertTtl(ttl, Life, Window);
    }

    [Fact]
    public async Task A_write_without_the_policy_option_stores_the_plain_value()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", Life, new CachePolicy { FailSafeEnabled = true }, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_SkipFailSafe_value_stores_no_window(bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();

        await node.Cache.GetOrAddWithExpirationAsync(key, _ => Task.FromResult(new GeneratedValue<string>("v") { SkipFailSafe = true }), Windowed, Ct);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stamped_write_frames_the_value(bool overStamp)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        if (overStamp)
        {
            (await node.Cache.SetAsync(key, "old", Life, Windowed, Ct)).Should().BeTrue();
        }

        var (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);
        var deadline = Now + Life;

        (await node.Redis.WriteIfStampAsync(key, "v", deadline, Windowed, stamp, Ct)).Should().Be(StampedWrite.Won);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(deadline));
        AssertTtl(ttl, Life, Window);
    }

    [Fact]
    public async Task A_stamped_write_whose_logical_deadline_has_passed_stores_nothing()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var deadline = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(11));
            return Task.CompletedTask;
        };

        (await node.Redis.WriteIfStampAsync(key, "v", deadline, Windowed, null, Ct)).Should().Be(StampedWrite.Failed);

        (await _rig.ReadRawAsync(id)).Bytes.Should().BeNull("the window does not keep it alive");
    }

    // A gate asked only at dispatch would store a frame after it closed.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_gate_that_closes_while_the_generator_runs_stores_the_plain_value(bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();

        await node.Cache.GetOrAddAsync<string>(
            key,
            _ =>
            {
                _rig.WriteGate.Close();
                return Task.FromResult<string?>("v");
            },
            Windowed,
            Ct);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Theory]
    [InlineData(new byte[] { 0x0E, 0x07, 1, 2 })]
    [InlineData(new byte[] { 0x0F, 1, 2 })]
    public async Task A_value_whose_bytes_start_with_a_reserved_byte_is_stored_plain_and_reads_back(byte[] value)
    {
        var a = await _rig.NodeAsync(serializer: new RawByteSerializerProxy());
        var b = await _rig.NodeAsync(serializer: new RawByteSerializerProxy());
        var (id, key) = NewKey();

        (await a.Cache.SetAsync(key, value, Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(value);
        AssertTtl(ttl, Life);
        if (value[0] == 0x0E)
        {
            (await a.Cache.GetAsync<byte[]>(key, Windowed, Ct)).Should().Equal(value);
            (await b.Cache.GetAsync<byte[]>(key, null, Ct)).Should().Equal(value);
        }
    }

    [Fact]
    public async Task A_write_with_no_expiry_under_the_policy_stores_the_plain_value_without_a_ttl()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", TimeSpan.MaxValue, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        ttl.Should().BeNull();
    }

    [Fact]
    public async Task With_the_gate_closed_the_plain_value_is_stored()
    {
        var node = await _rig.NodeAsync();
        _rig.WriteGate.Close();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    // Bytes built before a connect wait must not land as a frame once the gate closed.
    [Theory]
    [InlineData(Closing.Set)]
    [InlineData(Closing.CachedNull)]
    [InlineData(Closing.TryAdd)]
    [InlineData(Closing.GeneratedStore)]
    [InlineData(Closing.Fill)]
    [InlineData(Closing.StampedAbsent)]
    public async Task A_gate_that_closes_before_a_delayed_send_stores_the_plain_value(Closing call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var connect = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (call != Closing.GeneratedStore)
        {
            node.Connector.PendingConnect = connect;
        }

        Task<string?> PendAndGenerate(CancellationToken token)
        {
            node.Connector.PendingConnect = connect;
            return Task.FromResult<string?>("v");
        }

        var pending = call switch
        {
            Closing.Set => (Task)node.Cache.SetAsync(key, "v", Life, Windowed, Ct).AsTask(),
            Closing.CachedNull => node.Cache.SetAsync<string>(key, null, Life, Windowed, Ct).AsTask(),
            Closing.TryAdd => node.Cache.TryAddAsync(key, "v", Life, Windowed, Ct).AsTask(),
            Closing.GeneratedStore => node.Cache.GetOrAddAsync<string>(key, PendAndGenerate, Windowed, Ct).AsTask(),
            Closing.Fill => node.Cache.TryFillAsync(key, "v", Life, Windowed, Ct).AsTask(),
            _ => node.Redis.WriteIfStampAsync(key, "v", Now + Life, Windowed, null, Ct).AsTask(),
        };
        await WaitUntilAsync(() => node.Connector.PendingConnect is null);
        _rig.WriteGate.Close();
        connect.SetResult();
        await pending;

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(call == Closing.CachedNull ? [] : JsonV);
        AssertTtl(ttl, Life);
    }

    [Theory]
    [InlineData(Between.Set)]
    [InlineData(Between.ManySet)]
    [InlineData(Between.Fill)]
    [InlineData(Between.ManyFill)]
    public async Task A_gate_that_closes_between_two_attempts_stores_the_plain_value(Between call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        _rig.Pipelines.FailFirst = () =>
        {
            _rig.WriteGate.Close();
            return Task.CompletedTask;
        };

        _ = call switch
        {
            Between.Set => await node.Cache.SetAsync(key, "v", Life, Windowed, Ct),
            Between.ManySet => await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], Life, Windowed, Ct),
            Between.Fill => (await node.Cache.TryFillAsync(key, "v", Life, Windowed, Ct)).Outcome == FillOutcome.Added,
            _ => (await ((IFillManyTier)node.Redis).TryFillManyAsync([new KeyValuePair<CacheKey, string?>(key, "v")], Now + Life, Windowed, Ct))[0].Outcome == FillOutcome.Added,
        };

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    // The transaction after a refused script sends what the gate allows then, not what it allowed before the script.
    [Theory]
    [InlineData(Refused.StampedOverStamp)]
    [InlineData(Refused.SetIfChanged)]
    [InlineData(Refused.TryAddOverTombstone)]
    public async Task A_gate_that_closes_after_a_refused_script_stores_the_plain_value_in_the_transaction(Refused call)
    {
        var node = await _rig.NodeAsync(
            o =>
            {
                o.ReadScriptsEnabled = true;
                o.RemoveTombstone = call == Refused.TryAddOverTombstone ? TimeSpan.FromSeconds(1) : null;
            },
            user: _ => "-@scripting");
        var (id, key) = NewKey();
        (await node.Cache.SetAsync(key, "old", Life, Windowed, Ct)).Should().BeTrue();
        object? stamp = null;
        if (call == Refused.StampedOverStamp)
        {
            (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, Windowed, Ct);
        }
        else if (call == Refused.TryAddOverTombstone)
        {
            (await node.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        }

        var refused = false;
        _rig.OnCommand = command => refused |= command == "EVAL";
        _rig.WriteGate.Holding = () => refused ? "closed after the script" : null;

        _ = call switch
        {
            Refused.StampedOverStamp => await node.Redis.WriteIfStampAsync(key, "v", Now + Life, Windowed, stamp, Ct) == StampedWrite.Won,
            Refused.SetIfChanged => (await node.Cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, Life, Windowed, Ct)).Outcome == ChangeOutcome.Replaced,
            _ => await node.Cache.TryAddAsync(key, "v", Life, Windowed, Ct),
        };

        refused.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Fact]
    public async Task A_gate_that_opens_after_the_bytes_were_built_still_stores_the_plain_value()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        _rig.OnSerialize = () =>
        {
            _rig.OnSerialize = null;
            _rig.WriteGate.Close();
        };
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.WriteGate.Open();
            return Task.CompletedTask;
        };

        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Fact]
    public async Task A_plain_policy_never_asks_for_the_send_form()
    {
        var node = await _rig.NodeAsync(serializer: new RawByteSerializerProxy());
        _rig.WriteGate.Close();
        var (id, key) = NewKey();
        var looksFramed = EntryFrameVectors.WithInner((byte)'x');

        (await node.Cache.SetAsync(key, looksFramed, Life, null, Ct)).Should().BeTrue();

        (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(looksFramed, "the plain branch stores its bytes as given, with the gate closed");
    }

    // An add under a plain policy stores its bytes and lifetime as given, by NX and by the compare-and-set over an expired frame, with the gate closed.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_plain_TryAddAsync_never_asks_for_the_send_form(bool overAnExpiredFrame)
    {
        var node = await _rig.NodeAsync(serializer: new RawByteSerializerProxy());
        var (id, key) = NewKey();
        var life = TimeSpan.FromSeconds(180);
        if (overAnExpiredFrame)
        {
            (await node.Cache.SetAsync(key, JsonV, Life, null, Ct)).Should().BeTrue();
            (await _rig.Db.StringSetAsync(_rig.Raw(id), EntryFrame.Write(JsonV, Now - TimeSpan.FromSeconds(5), Window, null), Window)).Should().BeTrue();
        }

        _rig.WriteGate.Close();
        var looksFramed = EntryFrameVectors.WithInner((byte)'x');

        (await node.Cache.TryAddAsync(key, looksFramed, life, null, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(looksFramed, "the plain branch stores its bytes as given, with the gate closed");
        ttl.Should().NotBeNull();
        ttl!.Value.Should().BeGreaterThan(life - TimeSpan.FromSeconds(5), "the lifetime is the one requested").And.BeLessThanOrEqualTo(life);
    }

    // FailSafeLifetimeWarning.RedisWindow: a fractional window is floored once, and both the frame and the TTL the command sends use the floored one.
    [Fact]
    public async Task A_fractional_window_is_floored_in_the_frame_and_in_the_ttl_the_command_sends()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var policy = FrameWriteRig.Windowed(TimeSpan.FromSeconds(60.9), Life);
        var sent = new List<TimeSpan>();
        _rig.OnSend = (command, args) =>
        {
            if (command == "SET")
            {
                sent.AddRange(args?.OfType<TimeSpan>() ?? []);
            }
        };

        (await node.Cache.SetAsync(key, "v", Life, policy, Ct)).Should().BeTrue();

        _rig.OnSend = null;
        Frame((await _rig.ReadRawAsync(id)).Bytes).Window.Should().Be(TimeSpan.FromSeconds(60));
        sent.Should().Equal(Life + TimeSpan.FromSeconds(60));
    }

    [Fact]
    public async Task The_other_node_reads_the_value_and_expires_it_locally_at_the_logical_expiration()
    {
        var a = await _rig.NodeAsync();
        var b = await _rig.NodeAsync();
        var (_, key) = NewKey();
        var at = Now;

        (await a.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var entry = await b.Layered.GetCacheEntryAsync<string>(key, Windowed, Ct);
        entry.Value.Should().Be("v");
        entry.Expiration.Should().BeOnOrBefore(at + Life, "the logical expiration is the earlier of the frame's and the key's end less the window").And.BeAfter(at);
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        (await b.Layered.GetAsync<string>(key, Windowed, Ct)).Should().BeNull("the logical expiration passed on both tiers");
    }

    // A node whose option is off that answered the inner value of a windowed frame past its logical expiration would serve a copy that ended.
    [Fact]
    public async Task A_node_with_entry_metadata_off_unwraps_a_windowed_frame_and_ends_it_at_its_logical_expiration()
    {
        var writer = await _rig.NodeAsync();
        var reader = await _rig.NodeAsync(metadata: false);
        var (id, key) = NewKey();
        var at = Now;
        (await writer.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
        Frame((await _rig.ReadRawAsync(id)).Bytes);

        (await reader.Cache.GetAsync<string>(key, Windowed, Ct)).Should().Be("v", "the value read unwraps the frame");
        var entry = await reader.Cache.GetCacheEntryAsync<string>(key, Windowed, Ct);
        entry.Value.Should().Be("v", "the entry read unwraps it too");
        entry.Expiration.Should().BeOnOrBefore(at + Life).And.BeAfter(at);

        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));

        (await reader.Cache.GetAsync<string>(key, Windowed, Ct)).Should().BeNull("the logical expiration passed while the window keeps the key");
        (await reader.Cache.GetCacheEntryAsync<string>(key, Windowed, Ct)).Found.Should().BeFalse();
        (await _rig.ReadRawAsync(id)).Bytes.Should().NotBeNull("the window still holds the copy");
    }

    [Theory]
    [InlineData("get")]
    [InlineData("probe")]
    [InlineData("batch")]
    public async Task A_value_only_read_under_a_windowed_policy_takes_one_round_trip(string read)
    {
        var node = await _rig.NodeAsync();
        var (_, key) = NewKey();
        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
        _rig.Log.Take();

        var value = read switch
        {
            "get" => await node.Cache.GetAsync<string>(key, Windowed, Ct),
            "probe" => await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("generated"), Windowed, Ct),
            _ => (await node.Cache.GetAsync<string>([key], Windowed, Ct))[0].Value,
        };

        value.Should().Be("v");
        _rig.Log.Take().Select(c => c.Command).Should().Equal("MULTI", read == "batch" ? "MGET" : "GET", "PTTL", "EXEC");
    }

    [Theory]
    [InlineData("entry")]
    [InlineData("batch")]
    [InlineData("layered")]
    public async Task An_entry_read_under_a_windowed_policy_takes_one_transaction_and_no_other_read(string read)
    {
        var node = await _rig.NodeAsync();
        var (_, key) = NewKey();
        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
        _rig.Log.Take();

        var entry = read switch
        {
            "entry" => await node.Cache.GetCacheEntryAsync<string>(key, Windowed, Ct),
            "batch" => (await node.Cache.GetCacheEntriesAsync<string>([key], Windowed, Ct))[0].Value,
            _ => await node.Layered.GetCacheEntryAsync<string>(key, Windowed, Ct),
        };

        entry.Value.Should().Be("v");
        string[] readCommands = ["MULTI", "GET", "MGET", "PTTL", "EXEC", "EVAL_RO"];
        var reads = _rig.Log.Take().Select(c => c.Command).Where(readCommands.Contains);
        reads.Should().Equal(["MULTI", read == "batch" ? "MGET" : "GET", "PTTL", "EXEC"], "the layered cache's event stream sends commands of its own, which are no reads");
    }

    [Fact]
    public async Task A_replaced_unreadable_value_is_framed()
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(1));
        var (id, key) = NewKey();
        (await node.Cache.SetAsync(key, "seed", Life, null, Ct)).Should().BeTrue();
        var raw = _rig.Raw(id);
        await _rig.Db.KeyDeleteAsync(raw);
        var at = Now;

        var value = await node.Cache.GetOrAddAsync<string>(
            key,
            _ =>
            {
                _rig.Db.StringSet(raw, "not json{", TimeSpan.FromHours(1));
                return Task.FromResult<string?>("v");
            },
            Windowed,
            Ct);

        value.Should().Be("v");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(at + Life));
        AssertTtl(ttl, Life, Window);
    }

    // A fill that counted the instant again after the generator would store a frame that ends late.
    [Theory]
    [MemberData(nameof(FencedFills))]
    public async Task A_callers_instant_bounds_the_fenced_single_key_fill(Fill fill, Fenced7 row)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(1));
        var (id, key) = NewKey();
        var at = Now;
        var instant = row switch
        {
            Fenced7.Never => DateTimeOffset.MaxValue,
            Fenced7.ExpiryDuringGeneration or Fenced7.ExpiryDuringSerialization => at + Life,
            _ => at + TimeSpan.FromSeconds(30),
        };
        void AdvanceTwentySeconds() => _rig.Manual.Advance(TimeSpan.FromSeconds(20));

        Action? during = row switch
        {
            Fenced7.Future or Fenced7.ExpiryDuringGeneration => AdvanceTwentySeconds,
            Fenced7.GateFallback => () =>
            {
                AdvanceTwentySeconds();
                _rig.WriteGate.Close();
            },
            _ => null,
        };
        if (row == Fenced7.Repair)
        {
            (await node.Cache.SetAsync(key, "seed", Life, null, Ct)).Should().BeTrue();
            var raw = _rig.Raw(id);
            await _rig.Db.KeyDeleteAsync(raw);
            during = () => _rig.Db.StringSet(raw, "not json{", TimeSpan.FromHours(1));
        }

        if (row == Fenced7.ExpiryDuringSerialization)
        {
            _rig.OnSerialize = () =>
            {
                _rig.OnSerialize = null;
                AdvanceTwentySeconds();
            };
        }

        if (row == Fenced7.Retry)
        {
            _rig.Pipelines.FailFirst = () =>
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(4));
                return Task.CompletedTask;
            };
        }

        _rig.Log.Take();

        var (value, reported) = await FillAsync(node, fill, key, instant, during);

        value.Should().Be("v");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        switch (row)
        {
            case Fenced7.Future or Fenced7.Repair:
                Ms(Frame(bytes).Expiration).Should().Be(Ms(instant));
                AssertTtl(ttl, TimeSpan.FromSeconds(row == Fenced7.Future ? 10 : 30), Window);
                break;
            case Fenced7.Retry:
                Ms(Frame(bytes).Expiration).Should().Be(Ms(instant));
                AssertTtl(ttl, TimeSpan.FromSeconds(26), Window);
                break;
            case Fenced7.ExpiryDuringGeneration or Fenced7.ExpiryDuringSerialization:
                _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET").And.NotContain("EVAL");
                bytes.Should().BeNull();
                reported.Should().BeNull();
                return;
            case Fenced7.GateFallback:
                bytes.Should().Equal(JsonV);
                AssertTtl(ttl, Life);
                break;
            default:
                bytes.Should().Equal(JsonV);
                ttl.Should().BeNull();
                reported.Should().BeNull();
                return;
        }

        if (fill != Fill.GetOrAdd)
        {
            reported.Should().Be(instant);
        }
    }

    [Theory]
    [MemberData(nameof(PlainForms))]
    public async Task A_generators_own_expiration_bounds_the_plain_forms_too(Plain form, bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null, serializer: form == Plain.ReservedByte ? new RawByteSerializerProxy() : null);
        var (id, key) = NewKey();
        var instant = Now + TimeSpan.FromSeconds(30);
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(20));
            return Task.CompletedTask;
        };

        var expiration = await PlainFormAsync(node, form, key, instant);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(form == Plain.ReservedByte ? Reserved : JsonV);
        AssertTtl(ttl, TimeSpan.FromSeconds(10));
        expiration.Should().Be(instant);
    }

    [Theory]
    [InlineData(true, Generated.Result, false)]
    [InlineData(true, Generated.GetOrAdd, false)]
    [InlineData(true, Generated.WithExpiration, false)]
    [InlineData(false, Generated.Result, false)]
    [InlineData(false, Generated.GetOrAdd, false)]
    [InlineData(false, Generated.WithExpiration, false)]
    [InlineData(true, Generated.WithExpiration, true)]
    [InlineData(false, Generated.WithExpiration, true)]
    public async Task A_generated_store_that_never_expires_reports_no_expiration(bool option, Generated joined, bool generatorSaysNever)
    {
        var node = await _rig.NodeAsync(metadata: option);
        var (id, key) = NewKey();
        var distributed = generatorSaysNever ? Life : TimeSpan.MaxValue;
        var policy = option ? FrameWriteRig.Windowed(distributed: distributed) : new CachePolicy { DistributedExpiration = distributed };

        var result = await JoinedResultAsync(node, joined, key, policy, generatorSaysNever ? DateTimeOffset.MaxValue : null);

        result.Expiration.Should().BeNull();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        ttl.Should().BeNull();
    }

    [Theory]
    [InlineData(Plain.SkipFailSafe)]
    [InlineData(Plain.GateInGenerator)]
    [InlineData(Plain.GateBetweenAttempts)]
    [InlineData(Plain.ReservedByte)]
    public async Task A_generated_store_that_falls_back_to_plain_bytes_reports_their_end(Plain form)
    {
        var node = await _rig.NodeAsync(serializer: form == Plain.ReservedByte ? new RawByteSerializerProxy() : null);
        var (id, key) = NewKey();
        var until = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(5));
            return Task.CompletedTask;
        };

        var expiration = await PlainFormAsync(node, form, key, null);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(form == Plain.ReservedByte ? Reserved : JsonV);
        AssertTtl(ttl, Life - TimeSpan.FromSeconds(5));
        expiration.Should().Be(until);
    }

    // The unframed branch is the base build's store, whatever the generator and the reply do.
    [Theory]
    [InlineData(Generated.GetOrAdd, false)]
    [InlineData(Generated.WithExpiration, false)]
    [InlineData(Generated.Result, false)]
    [InlineData(Generated.GetOrAdd, true)]
    [InlineData(Generated.WithExpiration, true)]
    [InlineData(Generated.Result, true)]
    public async Task With_the_gate_closed_before_the_call_a_generated_store_is_todays_store(Generated joined, bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? TimeSpan.FromSeconds(1) : null);
        _rig.WriteGate.Close();
        var (id, key) = NewKey();
        var at = Now;
        _rig.Pipelines.AfterWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(5));
            return Task.CompletedTask;
        };

        var result = await JoinedResultAsync(node, joined, key);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
        result.Expiration.Should().Be(tombstone ? at + Life : at + TimeSpan.FromSeconds(5) + Life, tombstone ? "the fenced fill reports the deadline fixed before the fill" : "the ordinary store counts the lifetime from after the reply");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Each_attempt_of_a_store_with_an_instant_counts_from_its_own_send(bool many)
    {
        var node = await _rig.NodeAsync();
        var instant = Now + Life;

        async Task<ValueTask<bool>> StoreAsync(CacheKey key) => many
            ? node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], instant, Windowed, Ct)
            : node.Cache.SetAsync(key, "v", instant, Windowed, Ct);

        var (firstId, first) = NewKey();
        (await await StoreAsync(first)).Should().BeTrue();
        var (id, key) = NewKey();
        _rig.Pipelines.FailFirst = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(4));
            return Task.CompletedTask;
        };

        (await await StoreAsync(key)).Should().BeTrue();

        var (firstBytes, firstTtl) = await _rig.ReadRawAsync(firstId);
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(firstBytes);
        AssertTtl(firstTtl, Life, Window);
        AssertTtl(ttl, Life - TimeSpan.FromSeconds(4), Window);
    }

    [Theory]
    [InlineData(InstantCall.Set)]
    [InlineData(InstantCall.ManySet)]
    [InlineData(InstantCall.TryAdd)]
    public async Task A_gate_that_closes_after_dispatch_stores_the_plain_value_until_the_callers_instant(InstantCall call)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        var (stored, _) = await WithInstantAsync(node, call, key, id, Now + Life, seed: false, () =>
        {
            _rig.Pipelines.FailFirst = () =>
            {
                _rig.WriteGate.Close();
                return Task.CompletedTask;
            };
            _rig.Pipelines.BeforeWrite = () =>
            {
                _rig.Manual.Advance(TimeSpan.FromSeconds(3));
                return Task.CompletedTask;
            };
        });

        stored.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life - TimeSpan.FromSeconds(3));
    }

    [Theory]
    [InlineData(Generated.GetOrAdd)]
    [InlineData(Generated.WithExpiration)]
    [InlineData(Generated.Result)]
    public async Task A_generated_store_whose_deadline_passed_before_the_send_stores_nothing(Generated joined)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(20));
            _rig.Log.Take();
            return Task.CompletedTask;
        };

        var result = await JoinedResultAsync(node, joined, key);

        _rig.Log.Take().Select(c => c.Command).Should().NotContain("SET").And.NotContain("EVAL");
        result.Value.Should().Be("v");
        result.Expiration.Should().BeNull();
        (await _rig.ReadRawAsync(id)).Bytes.Should().BeNull();
    }

    // The fenced fill fixes its deadline before the fill, and a late reply moves neither the frame nor the report.
    [Theory]
    [InlineData(Generated.GetOrAdd, false)]
    [InlineData(Generated.WithExpiration, false)]
    [InlineData(Generated.Result, false)]
    [InlineData(Generated.GetOrAdd, true)]
    [InlineData(Generated.Result, true)]
    public async Task A_fenced_generated_fill_reports_the_frame_expiration_however_late_the_reply_is(Generated joined, bool callersInstant)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(1));
        var (id, key) = NewKey();
        var at = Now;
        DateTimeOffset? instant = callersInstant ? at + Life : null;
        _rig.Pipelines.AfterWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(5));
            return Task.CompletedTask;
        };

        var result = await JoinedResultAsync(node, joined, key, instant: instant);

        result.Expiration.Should().Be(at + Life);
        var (bytes, _) = await _rig.ReadRawAsync(id);
        Ms(Frame(bytes).Expiration).Should().Be(Ms(result.Expiration!.Value));
    }

    [Theory]
    [InlineData(ClientWrite.Set)]
    [InlineData(ClientWrite.GetOrAddMiss)]
    [InlineData(ClientWrite.TryAdd)]
    [InlineData(ClientWrite.ManySet)]
    [InlineData(ClientWrite.FencedGetOrAddFill)]
    [InlineData(ClientWrite.Stamped)]
    [InlineData(ClientWrite.Replace)]
    public async Task A_client_clock_cache_stores_a_deadline_frame_whose_expiration_is_the_key_deadline(ClientWrite call)
    {
        // The tombstone fences the get-or-add, which sends its fill and its replace of an unreadable value through FillGenerated.
        var fenced = call is ClientWrite.FencedGetOrAddFill or ClientWrite.Replace;
        var node = await _rig.NodeAsync(o =>
        {
            o.FrameClock = FrameClock.Client;
            o.RemoveTombstone = fenced ? TimeSpan.FromSeconds(1) : null;
        });
        var (id, key) = NewKey();
        object? stamp = null;
        RedisKey raw = default;
        if (call == ClientWrite.Stamped)
        {
            (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, null, Ct);
        }
        else if (call == ClientWrite.Replace)
        {
            // The raw key is found by a scan, so a seed names it before the generator plants the unreadable value.
            (await node.Cache.SetAsync(key, "seed", Life, null, Ct)).Should().BeTrue();
            raw = _rig.Raw(id);
            await _rig.Db.KeyDeleteAsync(raw);
        }

        var at = Now;
        var serverBefore = await ServerNowAsync();

        var stored = call switch
        {
            ClientWrite.Set => await node.Cache.SetAsync(key, "v", Life, null, Ct),
            ClientWrite.GetOrAddMiss or ClientWrite.FencedGetOrAddFill => await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), Life, null, Ct) == "v",
            ClientWrite.TryAdd => await node.Cache.TryAddAsync(key, "v", Life, null, Ct),
            ClientWrite.Stamped => await node.Redis.WriteIfStampAsync(key, "v", at + Life, null, stamp, Ct) == StampedWrite.Won,
            ClientWrite.Replace => await node.Cache.GetOrAddAsync<string>(
                key,
                _ =>
                {
                    _rig.Db.StringSet(raw, "not json{", TimeSpan.FromHours(1));
                    return Task.FromResult<string?>("v");
                },
                Life,
                null,
                Ct) == "v",
            _ => await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], Life, null, Ct),
        };

        stored.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes![..3].Should().Equal(0x0E, 0x01, 0x10);
        var frame = Frame(bytes);
        frame.HasDeadline.Should().BeTrue();
        Ms(frame.Expiration).Should().BeCloseTo(Ms(at + Life), 5);
        frame.Inner.ToArray().Should().Equal(JsonV);
        AssertTtl(ttl, Life);
        var elapsedOnServer = await ServerNowAsync() - serverBefore;
        (ttl!.Value + elapsedOnServer).Should().BeGreaterThanOrEqualTo(Life - TimeSpan.FromMilliseconds(1), "the TTL is the life less what the server counted since the write, with no window added");
    }

    [Fact]
    public async Task A_client_clock_cache_stores_the_never_sentinel_for_a_value_without_expiry()
    {
        var node = await ClientClockNodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", TimeSpan.MaxValue, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes![..3].Should().Equal(0x0E, 0x01, 0x10);
        BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(3)).Should().Be(long.MaxValue);
        Frame(bytes).Expiration.Should().Be(DateTimeOffset.MaxValue);
        ttl.Should().BeNull();
    }

    [Fact]
    public async Task A_server_clock_cache_stores_the_plain_value()
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", Life, null, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Fact]
    public async Task With_the_gate_closed_a_client_clock_cache_stores_the_plain_value()
    {
        var node = await ClientClockNodeAsync();
        _rig.WriteGate.Close();
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, "v", Life, null, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(JsonV);
        AssertTtl(ttl, Life);
    }

    [Fact]
    public async Task A_windowed_write_on_a_client_clock_cache_keeps_the_windowed_frame()
    {
        var node = await ClientClockNodeAsync();
        var (id, key) = NewKey();
        var at = Now;

        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes![..3].Should().Equal(0x0E, 0x01, 0x01);
        var frame = Frame(bytes);
        frame.Window.Should().Be(Window);
        Ms(frame.Expiration).Should().Be(Ms(at + Life));
        AssertTtl(ttl, Life, Window);
    }

    [Fact]
    public async Task A_value_that_starts_with_a_reserved_byte_stays_plain()
    {
        var node = await ClientClockNodeAsync(serializer: new RawByteSerializerProxy());
        var (id, key) = NewKey();

        (await node.Cache.SetAsync(key, Reserved, Life, null, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        bytes.Should().Equal(Reserved);
        AssertTtl(ttl, Life);
    }

    [Theory]
    [MemberData(nameof(RoomyWrites))]
    public async Task A_write_from_a_buffer_with_room_stores_the_bytes_the_codec_writes(Roomy call, bool windowed, int length)
    {
        var fenced = call == Roomy.Replace;
        var node = await PooledNodeAsync(o => o.RemoveTombstone = fenced ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        var value = new string('v', length);
        var policy = windowed ? Windowed : null;
        var validators = call == Roomy.Validated ? EntryValidators.From("\"tag\"", Now.AddDays(-1)) : null;
        object? stamp = null;
        RedisKey raw = default;
        if (call == Roomy.Stamped)
        {
            (_, stamp) = await node.Redis.ReadStampedAsync<string>(key, policy, Ct);
        }
        else if (call == Roomy.Replace)
        {
            // The raw key is found by a scan, so a seed names it before the generator plants the unreadable value.
            (await node.Cache.SetAsync(key, "seed", Life, policy, Ct)).Should().BeTrue();
            raw = _rig.Raw(id);
            await _rig.Db.KeyDeleteAsync(raw);
        }

        var at = Now;
        WriteAnchor.Validate(_rig.Clock, at + Life, out var anchor);

        var stored = call switch
        {
            Roomy.Set => await node.Cache.SetAsync(key, value, Life, policy, Ct),
            Roomy.TryAdd => await node.Cache.TryAddAsync(key, value, Life, policy, Ct),
            Roomy.ManySet => await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, value)], Life, policy, Ct),
            Roomy.GetOrAddMiss => await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>(value), Life, policy, Ct) == value,
            Roomy.TryFill => (await node.Cache.TryFillAsync(key, value, Life, policy, Ct)).Outcome == FillOutcome.Added,
            Roomy.SetIfChanged => (await node.Cache.SetIfChangedAsync(key, value, StringComparer.Ordinal, Life, policy, Ct)).Outcome == ChangeOutcome.Filled,
            Roomy.FillMany => (await ((IFillManyTier)node.Redis).TryFillManyAsync([new KeyValuePair<CacheKey, string?>(key, value)], at + Life, policy, Ct))[0].Outcome == FillOutcome.Added,
            Roomy.Stamped => await node.Redis.WriteIfStampAsync(key, value, at + Life, policy, stamp, Ct) == StampedWrite.Won,
            Roomy.Replace => await node.Cache.GetOrAddAsync<string>(
                key,
                _ =>
                {
                    _rig.Db.StringSet(raw, "not json{", TimeSpan.FromHours(1));
                    return Task.FromResult<string?>(value);
                },
                Life,
                policy,
                Ct) == value,
            _ => await ((IValidatorWriteTier)node.Redis).SetAsync(key, value, at + Life, anchor, validators!, policy, Ct),
        };

        stored.Should().BeTrue();
        var inner = JsonSerializer.SerializeToUtf8Bytes(value);
        var etagLength = EntryFrame.MeasureETag(validators?.ETag, out _);
        var expected = windowed
            ? EntryFrame.Write(inner, at + Life, Window, validators, etagLength)
            : EntryFrame.WriteDeadline(inner, at + Life, validators, etagLength);
        AssertSameBytes((await _rig.ReadRawAsync(id)).Bytes, expected);
    }

    [Fact]
    public async Task A_server_clock_write_with_validators_from_a_buffer_with_room_stores_the_bytes_the_codec_writes()
    {
        var node = await PooledNodeAsync(o => o.FrameClock = FrameClock.Server);
        var (id, key) = NewKey();
        var value = new string('v', SmallValue);
        var validators = EntryValidators.From("\"tag\"", Now.AddDays(-1));
        var at = Now;
        WriteAnchor.Validate(_rig.Clock, at + Life, out var anchor);

        (await ((IValidatorWriteTier)node.Redis).SetAsync(key, value, at + Life, anchor, validators!, null, Ct)).Should().BeTrue();

        AssertSameBytes((await _rig.ReadRawAsync(id)).Bytes, EntryFrame.Write(JsonSerializer.SerializeToUtf8Bytes(value), at + Life, TimeSpan.Zero, validators));
    }

    // A gate closed before the call gives no spec, so no room is kept. This one closes after the write took its spec: the room is there and stays unused.
    [Theory]
    [InlineData(SmallValue)]
    [InlineData(RentedValue)]
    public async Task With_the_gate_closed_a_buffer_with_room_stores_the_plain_value(int length)
    {
        var node = await PooledNodeAsync();
        var (id, key) = NewKey();
        var value = new string('v', length);
        EntryFrame.MaxHeadLength(node.Redis.FrameFor(null)).Should().BePositive("the write takes its spec with the gate open, so it keeps room before the value");

        var got = await node.Cache.GetOrAddAsync<string>(
            key,
            _ =>
            {
                _rig.WriteGate.Close();
                return Task.FromResult<string?>(value);
            },
            Life,
            null,
            Ct);

        got.Should().Be(value);
        AssertSameBytes((await _rig.ReadRawAsync(id)).Bytes, JsonSerializer.SerializeToUtf8Bytes(value));
    }

    [Fact]
    public async Task A_memory_serializer_of_the_application_keeps_the_bytes_before_its_memory()
    {
        var proxy = new OffsetMemoryProxy();
        var node = await PooledNodeAsync(serializer: proxy);
        var (id, key) = NewKey();
        var at = Now;

        (await node.Cache.SetAsync(key, "v", Life, null, Ct)).Should().BeTrue();

        AssertSameBytes((await _rig.ReadRawAsync(id)).Bytes, EntryFrame.WriteDeadline(JsonV, at + Life, null, 0));
        proxy.Lent.Should().NotBeNull();
        proxy.Lent.AsSpan(0, OffsetMemoryProxy.Offset).ToArray().Should().OnlyContain(b => b == OffsetMemoryProxy.Filler);
        proxy.Lent.AsSpan(OffsetMemoryProxy.Offset).ToArray().Should().Equal(JsonV);
    }

    [Fact]
    public async Task A_reserved_first_byte_stays_plain_and_leaves_its_room_alone()
    {
        var node = await PooledNodeAsync();
        var buffer = WithRoom(Reserved, room: 16);

        var (stored, life) = node.Redis.Framed(buffer.AsMemory(16), Life, node.Redis.FrameFor(null), headRoom: 16);

        ((byte[]?)stored).Should().Equal(Reserved);
        life.Should().Be(Life);
        buffer.AsSpan(0, 16).ToArray().Should().OnlyContain(b => b == OffsetMemoryProxy.Filler);
    }

    [Fact]
    public async Task Framing_a_payload_again_in_place_gives_a_correct_frame_and_ends_the_first_one()
    {
        var node = await PooledNodeAsync();
        var validators = EntryValidators.From("\"tag\"", Now.AddDays(-1));
        var etagLength = EntryFrame.MeasureETag(validators!.ETag, out _);
        var windowed = node.Redis.FrameFor(Windowed, validators);
        var buffer = WithRoom(JsonV, room: 64);
        var at = Now;
        var firstFrame = EntryFrame.WriteDeadline(JsonV, at + Life, null, 0);

        // The first result is kept as it is returned: a view of the buffer, whose 11 byte head ends where the value starts.
        var first = node.Redis.Framed(buffer.AsMemory(64), Life, node.Redis.FrameFor(null), headRoom: 64).Stored;
        ((ReadOnlyMemory<byte>)first).ToArray().Should().Equal(firstFrame);

        // The second head is longer and ends at the same place, so it is written over the first one.
        var second = node.Redis.FramedUntil(buffer.AsMemory(64), at + (2 * Life), windowed, headRoom: 64).Stored;

        var secondFrame = ((ReadOnlyMemory<byte>)second).ToArray();
        secondFrame.Should().Equal(EntryFrame.Write(JsonV, at + (2 * Life), Window, validators, etagLength));
        secondFrame.Should().Equal((byte[]?)node.Redis.FramedUntil(JsonV, at + (2 * Life), windowed).Stored, "the copy path writes the same bytes");
        secondFrame.Length.Should().BeGreaterThan(firstFrame.Length);
        buffer.AsSpan(64).ToArray().Should().Equal(JsonV);

        // The contract of the room: the first result is valid only until the payload is framed again. It now shows the end of the second frame.
        var stale = ((ReadOnlyMemory<byte>)first).ToArray();
        stale.Should().NotEqual(firstFrame);
        stale.Should().Equal(secondFrame[^firstFrame.Length..]);
        EntryFrame.TryRead(stale, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_head_longer_than_the_room_is_written_into_a_copy()
    {
        var node = await PooledNodeAsync();
        var validators = EntryValidators.From("\"a-tag-longer-than-the-room\"", null);
        var etagLength = EntryFrame.MeasureETag(validators!.ETag, out _);
        var buffer = WithRoom(JsonV, room: EntryFrame.DeadlineHeadLength);
        var at = Now;

        var stored = node.Redis.Framed(buffer.AsMemory(EntryFrame.DeadlineHeadLength), Life, node.Redis.FrameFor(null, validators), headRoom: EntryFrame.DeadlineHeadLength).Stored;

        ((byte[]?)stored).Should().Equal(EntryFrame.WriteDeadline(JsonV, at + Life, validators, etagLength));
        buffer.AsSpan(0, EntryFrame.DeadlineHeadLength).ToArray().Should().OnlyContain(b => b == OffsetMemoryProxy.Filler);
    }

    [Fact]
    public async Task A_frame_completed_in_place_starts_in_the_room_of_the_serialized_buffer()
    {
        var node = await PooledNodeAsync();
        var buffer = WithRoom(JsonV, room: 16);

        ReadOnlyMemory<byte> stored = node.Redis.Framed(buffer.AsMemory(16), Life, node.Redis.FrameFor(null), headRoom: 16).Stored;

        System.Runtime.InteropServices.MemoryMarshal.TryGetArray(stored, out var segment).Should().BeTrue();
        segment.Array.Should().BeSameAs(buffer);
        segment.Offset.Should().Be(16 - EntryFrame.DeadlineHeadLength);
        buffer.AsSpan(0, segment.Offset).ToArray().Should().OnlyContain(b => b == OffsetMemoryProxy.Filler);
    }

    private static bool Fenced(InstantCall call) => call is InstantCall.GetOrAddFenced or InstantCall.ResultFenced or InstantCall.BatchGetOrAddFenced or InstantCall.TryAddOverTombstone;

    private static (string Id, CacheKey Key) NewKey(string? tag = null)
    {
        var id = Guid.NewGuid().ToString("N");
        return (id, tag is null ? $"w:{id}" : $"{{{tag}}}w:{id}");
    }

    private static EntryFrame Frame(byte[]? bytes)
    {
        bytes.Should().NotBeNull();
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue("the stored value is a frame");
        return frame;
    }

    private static long Ms(DateTimeOffset at) => at.ToUnixTimeMilliseconds();

    private static void AssertTtl(TimeSpan? ttl, TimeSpan maximumLife, TimeSpan window = default, string because = "")
    {
        ttl.Should().NotBeNull();
        ttl!.Value.Should().BeLessThanOrEqualTo(maximumLife + window, because).And.BeGreaterThan(window, because);
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition())
        {
            await Task.Yield();
            timeout.Token.ThrowIfCancellationRequested();
        }
    }

    private static async Task GenerateAsync(FrameWriteRig.Node node, Generated call, CacheKey key)
    {
        switch (call)
        {
            case Generated.GetOrAdd:
                (await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), Windowed, Ct)).Should().Be("v");
                break;
            case Generated.WithExpiration:
                (await node.Cache.GetOrAddWithExpirationAsync(key, _ => Task.FromResult(new GeneratedValue<string>("v")), Windowed, Ct)).Should().Be("v");
                break;
            default:
                (await node.Cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("v"), Windowed, Ct)).Value.Should().Be("v");
                break;
        }
    }

    private static byte[] WithRoom(byte[] value, int room)
    {
        var buffer = new byte[room + value.Length];
        buffer.AsSpan(0, room).Fill(OffsetMemoryProxy.Filler);
        value.CopyTo(buffer, room);
        return buffer;
    }

    private static void AssertSameBytes(byte[]? actual, byte[] expected)
    {
        actual.Should().NotBeNull();
        actual.Should().HaveCount(expected.Length);
        actual.AsSpan(0, Math.Min(64, actual!.Length)).ToArray().Should().Equal(expected.AsSpan(0, Math.Min(64, expected.Length)).ToArray());
        actual.AsSpan().SequenceEqual(expected).Should().BeTrue("the bytes past the head are the serialized value");
    }

    private async Task<DateTimeOffset> ServerNowAsync()
    {
        var time = (RedisResult[])(await _rig.Db.ExecuteAsync("TIME"))!;
        return DateTimeOffset.FromUnixTimeMilliseconds(((long)time[0] * 1000) + ((long)time[1] / 1000));
    }

    /// <summary>A client-clock node on the built-in JSON serializer itself, or on <paramref name="serializer"/> as it is, where the rig would wrap either.</summary>
    private Task<FrameWriteRig.Node> PooledNodeAsync(Action<RedisCacheOptions>? configure = null, ISerializerProxy<byte[]>? serializer = null) =>
        _rig.NodeAsync(
            o =>
            {
                o.FrameClock = FrameClock.Client;
                configure?.Invoke(o);
            },
            services: s => s.AddSingleton<ISerializerProxy<byte[]>>(serializer ?? new SystemJsonByteSerializerProxy()));

    private Task<FrameWriteRig.Node> ClientClockNodeAsync(ISerializerProxy<byte[]>? serializer = null) =>
        _rig.NodeAsync(o => o.FrameClock = FrameClock.Client, serializer);

    /// <summary>A result call alone, or one that joined the run of <paramref name="joined"/> while its generator waited.</summary>
    private async Task<CacheResult<string>> JoinedResultAsync(FrameWriteRig.Node node, Generated joined, CacheKey key, CachePolicy? policy = null, DateTimeOffset? own = null, DateTimeOffset? instant = null, Action? during = null)
    {
        policy ??= Windowed;
        var results = node.Cache;
        if (joined == Generated.Result)
        {
            Task<string?> Generate(CancellationToken token)
            {
                during?.Invoke();
                return Task.FromResult<string?>("v");
            }

            return instant is { } callersInstant
                ? await results.GetOrAddResultAsync<string>(key, Generate, callersInstant, policy, Ct)
                : await results.GetOrAddResultAsync<string>(key, Generate, policy, Ct);
        }

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> PlainGenerator(CancellationToken token)
        {
            started.SetResult();
            await release.Task;
            during?.Invoke();
            return "v";
        }

        async Task<GeneratedValue<string>> Expiring(CancellationToken token)
        {
            started.SetResult();
            await release.Task;
            during?.Invoke();
            return new GeneratedValue<string>("v") { Expiration = own };
        }

        var run = joined == Generated.GetOrAdd
            ? (instant is { } at
                ? node.Cache.GetOrAddAsync<string>(key, PlainGenerator, at, policy, Ct).AsTask()
                : node.Cache.GetOrAddAsync<string>(key, PlainGenerator, policy, Ct).AsTask())
            : node.Cache.GetOrAddWithExpirationAsync(key, Expiring, policy, Ct).AsTask();
        await started.Task;
        var result = instant is { } joinedAt
            ? results.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("unused"), joinedAt, policy, Ct).AsTask()
            : results.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("unused"), policy, Ct).AsTask();
        release.SetResult();
        await run;
        return await result;
    }

    /// <summary>The call with <paramref name="instant"/>; <paramref name="arm"/> runs after the key is prepared, so the hooks it sets are the call's own.</summary>
    private async Task<(bool Stored, DateTimeOffset? Reported)> WithInstantAsync(FrameWriteRig.Node node, InstantCall call, CacheKey key, string id, DateTimeOffset instant, bool seed, Action arm)
    {
        if (seed && call is InstantCall.Set or InstantCall.ManySet)
        {
            (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        }

        if (call == InstantCall.TryAddOverTombstone)
        {
            (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
            (await node.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        }

        arm();
        var results = node.Cache;
        switch (call)
        {
            case InstantCall.Set:
                return (await node.Cache.SetAsync(key, "v", instant, Windowed, Ct), null);
            case InstantCall.ManySet:
                return (await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], instant, Windowed, Ct), null);
            case InstantCall.TryAdd or InstantCall.TryAddOverTombstone:
                return (await node.Cache.TryAddAsync(key, "v", instant, Windowed, Ct), null);
            case InstantCall.GetOrAdd or InstantCall.GetOrAddFenced:
                (await node.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct)).Should().Be("v");
                return (await HoldsFrameAsync(id), null);
            case InstantCall.Result or InstantCall.ResultFenced:
                var result = await results.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("v"), instant, Windowed, Ct);
                result.Value.Should().Be("v");
                return (result.Expiration is not null, result.Expiration);
            default:
                var batch = await node.Cache.GetOrAddAsync<string, string>([new(key, "s")], (states, _) => Task.FromResult(states.Select(s => new KeyValuePair<string, string?>(s, "v")).ToArray()), instant, Windowed, Ct);
                batch[0].Value.Should().Be("v");
                return (await HoldsFrameAsync(id), null);
        }
    }

    private async Task<(string? Value, DateTimeOffset? Reported)> FillAsync(FrameWriteRig.Node node, Fill fill, CacheKey key, DateTimeOffset instant, Action? during)
    {
        if (fill == Fill.GetOrAdd)
        {
            var value = await node.Cache.GetOrAddAsync<string>(
                key,
                _ =>
                {
                    during?.Invoke();
                    return Task.FromResult<string?>("v");
                },
                instant,
                Windowed,
                Ct);
            return (value, null);
        }

        var result = await JoinedResultAsync(node, fill == Fill.Result ? Generated.Result : Generated.GetOrAdd, key, instant: instant, during: during);
        return (result.Value, result.Expiration);
    }

    /// <summary>The expiration a result call reports after it joined a run of the generator's own expiration, which falls back to one of the plain forms.</summary>
    private async Task<DateTimeOffset?> PlainFormAsync(FrameWriteRig.Node node, Plain form, CacheKey key, DateTimeOffset? own)
    {
        Action? during = form == Plain.GateInGenerator ? _rig.WriteGate.Close : null;
        if (form == Plain.GateBetweenAttempts)
        {
            _rig.Pipelines.FailFirst = () =>
            {
                _rig.WriteGate.Close();
                return Task.CompletedTask;
            };
        }

        return form == Plain.ReservedByte
            ? await JoinedExpiringAsync(node, key, new GeneratedValue<byte[]>(Reserved) { Expiration = own }, during)
            : await JoinedExpiringAsync(node, key, new GeneratedValue<string>("v") { Expiration = own, SkipFailSafe = form == Plain.SkipFailSafe }, during);
    }

    private async Task<DateTimeOffset?> JoinedExpiringAsync<T>(FrameWriteRig.Node node, CacheKey key, GeneratedValue<T> generated, Action? during)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<GeneratedValue<T>> Generate(CancellationToken token)
        {
            started.SetResult();
            await release.Task;
            during?.Invoke();
            return generated;
        }

        var run = node.Cache.GetOrAddWithExpirationAsync(key, Generate, Windowed, Ct).AsTask();
        await started.Task;
        var result = node.Cache.GetOrAddResultAsync<T>(key, _ => Task.FromResult<T?>(default), Windowed, Ct).AsTask();
        release.SetResult();
        await run;
        return (await result).Expiration;
    }

    private async Task<bool> HoldsFrameAsync(string id) => (await _rig.ReadRawAsync(id)).Bytes is { } bytes && EntryFrame.TryRead(bytes, out _);

    /// <summary>Lends memory that starts 32 bytes into an array it owns, so a write before the memory shows.</summary>
    private sealed class OffsetMemoryProxy : IMemorySerializerProxy
    {
        public const int Offset = 32;
        public const byte Filler = 0xAA;

        private readonly SystemJsonByteSerializerProxy _json = new();

        public byte[]? Lent { get; private set; }

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value)
        {
            var bytes = _json.Serialize(value)!;
            var lent = new byte[Offset + bytes.Length];
            lent.AsSpan(0, Offset).Fill(Filler);
            bytes.CopyTo(lent, Offset);
            Lent = lent;
            return lent.AsMemory(Offset);
        }

        public byte[]? Serialize(object? value) => _json.Serialize(value);

        public T? Deserialize<T>(byte[]? value) => _json.Deserialize<T>(value);

        public bool TryDeserialize<T>(string? value, out T? result) => _json.TryDeserialize(value, out result);

        public bool TryDeserialize<T>(object? value, out T? result) => _json.TryDeserialize(value, out result);
    }
}
