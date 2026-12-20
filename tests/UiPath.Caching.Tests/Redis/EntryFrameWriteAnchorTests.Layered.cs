namespace UiPath.Caching.Tests.Redis;

// The layered cache hands its write anchor to the Redis tier: the UTC clock is set back after the layered origin made its deadline.
public sealed partial class EntryFrameWriteAnchorTests
{
    private static readonly TimeSpan StepBack = TimeSpan.FromSeconds(-10);

    public enum Handoff
    {
        Foreground,
        Background,
        Batch,
        ManySet,
        TryAdd,
        GeneratedStore,
        TryFill,
        FencedFill,
        SetIfChangedAbsent,
        SetIfChangedHeld,
        Migration,
        Stamped,
    }

    public enum Deadline
    {
        Instant,
        Duration,
        Policy,
    }

    public enum Origin
    {
        Set,
        ManySet,
        BatchGetOrAdd,
        TryFill,
        SetIfChanged,
        PolicyMiss,
        ResultMiss,
        GeneratedStore,
    }

    public enum Step
    {
        AfterUtc,
        InKeyStrategy,
    }

    public static CachePolicy RehydratingPolicy { get; } = new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeDistributedMaxStaleAge = Window,
        DistributedExpiration = TimeSpan.FromSeconds(30),
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions { Threshold = 0.1, BaseCooldown = TimeSpan.FromSeconds(1), MaxCooldown = TimeSpan.FromMinutes(1), TimeoutFraction = 0.5, Name = "anchor" },
    };

    public static TheoryData<Handoff, Deadline, TierShape> Handoffs
    {
        get
        {
            var data = new TheoryData<Handoff, Deadline, TierShape>();
            foreach (var handoff in Enum.GetValues<Handoff>())
            {
                foreach (var deadline in Enum.GetValues<Deadline>())
                {
                    foreach (var shape in Enum.GetValues<TierShape>())
                    {
                        var seam = handoff is Handoff.Migration;
                        var stamped = handoff is Handoff.Stamped;
                        if ((seam && (deadline != Deadline.Instant || shape != TierShape.Layered))
                            || (stamped && (deadline != Deadline.Policy || shape != TierShape.Layered)))
                        {
                            continue;
                        }

                        data.Add(handoff, deadline, shape);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<Origin, Deadline, Step> Origins
    {
        get
        {
            var data = new TheoryData<Origin, Deadline, Step>();
            foreach (var origin in Enum.GetValues<Origin>())
            {
                foreach (var deadline in Enum.GetValues<Deadline>())
                {
                    if (origin is Origin.PolicyMiss or Origin.ResultMiss or Origin.GeneratedStore && deadline != Deadline.Policy)
                    {
                        continue;
                    }

                    foreach (var step in Enum.GetValues<Step>())
                    {
                        data.Add(origin, deadline, step);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<TierShape?, bool, string, int, int, int> Ordinary =>
        new()
        {
            { null, false, "off", 0, 0, 2 },
            { null, true, "unframed", 0, 0, 3 },
            { null, true, "framed", 0, 0, 2 },
            { null, true, "relative", 0, 0, 2 },
            { null, true, "never", 0, 0, 0 },
            { null, true, "batch", 0, 0, 2 },
            { TierShape.Layered, false, "set", 0, 1, 2 },
            { TierShape.Layered, true, "set", 0, 1, 2 },
            { TierShape.Layered, true, "set-unframed", 0, 1, 3 },
            { TierShape.Layered, true, "never", 0, 1, 0 },
            { TierShape.Layered, true, "relative", 0, 1, 2 },
            { TierShape.Layered, false, "hit-explicit", 0, 1, 0 },
            { TierShape.Layered, true, "hit-explicit", 0, 1, 1 },
            { TierShape.Layered, false, "hit-policy", 0, 0, 0 },
            { TierShape.Layered, true, "hit-policy", 0, 0, 0 },
            { TierShape.Layered, false, "miss-policy", 0, 1, 0 },
            { TierShape.Layered, true, "miss-policy", 0, 1, 4 },
            { TierShape.Layered, false, "miss-explicit", 0, 1, 0 },
            { TierShape.Layered, true, "miss-explicit", 0, 1, 4 },
            { TierShape.TwoLevels, false, "set", 1, 2, 2 },
            { TierShape.TwoLevels, true, "set", 1, 1, 2 },
            { TierShape.TwoLevels, true, "never", 1, 1, 0 },
            { TierShape.TwoLevels, false, "hit-explicit", 1, 1, 0 },
            { TierShape.TwoLevels, true, "hit-explicit", 1, 1, 1 },
            { TierShape.TwoLevels, true, "hit-policy", 0, 0, 0 },
        };

    // Without it the Redis tier takes a new anchor at its entry, after the step, and sends 19 seconds plus the window.
    [Theory]
    [MemberData(nameof(Handoffs))]
    public async Task A_layered_write_hands_its_anchor_to_the_Redis_tier(Handoff handoff, Deadline deadline, TierShape shape)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = handoff == Handoff.FencedFill ? TimeSpan.FromSeconds(1) : null);
        var (id, key) = NewKey();
        var stack = node.StackOf(shape, seam: handoff != Handoff.Migration);
        var policy = handoff switch
        {
            Handoff.Background => new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window, DistributedExpiration = Life, BackgroundDistributedWrite = true },
            Handoff.Stamped => RehydratingPolicy,
            _ => Windowed,
        };
        var landed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await PrepareLayeredAsync(stack.Top, handoff, key, policy);
        var start = Now;
        _rig.Pipelines.AfterWrite = () =>
        {
            landed.TrySetResult();
            return Task.CompletedTask;
        };
        stack.Bottom.OnWrite = () =>
        {
            _rig.Manual.Advance(TimeSpan.FromSeconds(1));
            _rig.Manual.StepUtc(StepBack);
        };

        await LayeredCallAsync(stack.Top, handoff, deadline, key, policy, start + Life);
        await landed.Task.WaitAsync(Ct);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        if (handoff == Handoff.Stamped)
        {
            frame.Expiration.Should().BeAfter(start, "the rehydrate wrote its fresh value");
        }
        else
        {
            frame.Expiration.ToUnixTimeMilliseconds().Should().Be((start + Life).ToUnixTimeMilliseconds(), "the frame expiration is the layered origin's instant");
        }

        if (shape == TierShape.AppCache)
        {
            ttl!.Value.Should().BeGreaterThan(TimeSpan.FromSeconds(15) + Window, "an application's own cache takes the public instant, so the Redis tier takes a new anchor at its entry");
            return;
        }

        var left = (handoff == Handoff.Stamped ? RehydratingPolicy.DistributedExpiration!.Value : Life) - TimeSpan.FromSeconds(1);
        ttl!.Value.Should().BeLessThanOrEqualTo(left + Window).And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
        if (handoff != Handoff.Stamped && handoff != Handoff.Migration)
        {
            var local = await stack.Top.GetCacheEntryAsync<string>(key, Windowed, Ct);
            if (local.Found)
            {
                local.Expiration.ToUnixTimeMilliseconds().Should().Be(frame.Expiration.ToUnixTimeMilliseconds(), "the local copy ends where the frame does");
            }
        }
    }

    // The timestamp is read before the UTC reading that makes or validates the deadline, and the step that falls right after that reading is in the anchored life.
    [Theory]
    [MemberData(nameof(Origins))]
    public async Task A_layered_origin_that_steps_the_clock_back_keeps_its_own_life(Origin origin, Deadline deadline, Step step)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var stepper = new SteppingStrategy(_rig);
        var stack = node.StackOf(TierShape.Layered, stepper);
        var start = Now;
        _rig.Clock.Reset();
        if (step == Step.AfterUtc)
        {
            _rig.Clock.AfterTimestamp = () => _rig.Clock.AfterUtc = _ => _rig.Manual.StepUtc(StepBack);
        }
        else
        {
            stepper.Armed = true;
        }

        await OriginCallAsync(stack.Top, origin, deadline, key, start + Life);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be((start + Life).ToUnixTimeMilliseconds());
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window, "the life is the deadline's at its origin, and never that life plus the 10 seconds of the step").And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
        var readings = string.Concat(_rig.Clock.Readings);
        var first = readings.IndexOf('T', StringComparison.Ordinal);
        first.Should().BeGreaterThanOrEqualTo(0);
        readings[first + 1].Should().Be('U', "the timestamp comes right before the UTC reading that makes the deadline, with no capture between");
    }

    // A capture that read UTC before the timestamp would give the anchor the 5 seconds of the gap.
    [Theory]
    [InlineData(null)]
    [InlineData(TierShape.Layered)]
    [InlineData(TierShape.TwoLevels)]
    public async Task The_anchor_is_taken_before_the_UTC_reading(TierShape? shape)
    {
        var node = await _rig.NodeAsync();
        var (id, key) = NewKey();
        var top = shape is { } tiers ? node.StackOf(tiers).Top : node.Cache;
        var instant = Now + TimeSpan.FromSeconds(20);
        _rig.Clock.AfterTimestamp = () => _rig.Manual.Advance(TimeSpan.FromSeconds(5));

        (await top.SetAsync(key, "v", instant, Windowed, Ct)).Should().BeTrue();

        // The anchored life is the instant less the later UTC reading, 15 seconds, and the send comes 5 monotonic seconds after the timestamp.
        var (_, ttl) = await _rig.ReadRawAsync(id);
        ttl!.Value.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(10) + Window).And.BeGreaterThan(Window, "the window is there; the time between the SET and the PTTL read is real time, so no lower bound counts it");
    }

    // The query runs on both answers, no timestamp is read with the option off, and one capture with it on.
    [Theory]
    [MemberData(nameof(Ordinary))]
    public async Task The_write_anchor_leaves_the_ordinary_paths_as_they_were(TierShape? shape, bool metadata, string path, int middleQueries, int bottomQueries, int timestamps)
    {
        var node = await _rig.NodeAsync(metadata: metadata);
        var (_, key) = NewKey();
        if (shape is not { } tiers)
        {
            await DirectOrdinaryAsync(node, path, key, timestamps);
            return;
        }

        var stack = node.StackOf(tiers);
        var policy = metadata && path != "set-unframed" ? Windowed : new CachePolicy { DistributedExpiration = Life };
        if (path.StartsWith("hit", StringComparison.Ordinal))
        {
            (await stack.Top.SetAsync(key, "v", TimeSpan.FromMinutes(5), policy, Ct)).Should().BeTrue();
        }

        _rig.Clock.Reset();
        stack.Bottom.Reset();
        stack.Middle.Reset();

        switch (path)
        {
            case "never":
                (await stack.Top.SetAsync(key, "v", DateTimeOffset.MaxValue, policy, Ct)).Should().BeTrue();
                break;
            case "relative":
                (await stack.Top.SetAsync(key, "v", Life, policy, Ct)).Should().BeTrue();
                break;
            case "hit-explicit" or "miss-explicit":
                (await stack.Top.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), Now + Life, policy, Ct)).Should().Be("v");
                break;
            case "hit-policy" or "miss-policy":
                (await stack.Top.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), policy, Ct)).Should().Be("v");
                break;
            default:
                (await stack.Top.SetAsync(key, "v", Now + Life, policy, Ct)).Should().BeTrue();
                break;
        }

        _rig.Clock.Timestamps.Should().Be(timestamps, "one capture at the origin, one timestamp per evaluation of a framed send, and one at the call and one at the send of a send without an anchor ({0})", string.Concat(_rig.Clock.Readings));
        stack.Bottom.Queries.Should().Be(bottomQueries, "the query of the tier the layered cache asks, once per call and level");
        stack.Middle.Queries.Should().Be(middleQueries);
    }

    private static async Task LayeredCallAsync(ICache cache, Handoff handoff, Deadline deadline, CacheKey key, CachePolicy policy, DateTimeOffset instant)
    {
        KeyValuePair<CacheKey, string?>[] pair = [new(key, "v")];
        switch (handoff)
        {
            case Handoff.Foreground or Handoff.Background:
                (await (deadline switch
                {
                    Deadline.Instant => cache.SetAsync(key, "v", instant, policy, Ct),
                    Deadline.Duration => cache.SetAsync(key, "v", Life, policy, Ct),
                    _ => cache.SetAsync(key, "v", policy, Ct),
                })).Should().BeTrue();
                break;
            case Handoff.Batch:
                (await (deadline switch
                {
                    Deadline.Instant => cache.SetAsync(pair, instant, policy, Ct),
                    Deadline.Duration => cache.SetAsync(pair, Life, policy, Ct),
                    _ => cache.SetAsync(pair, policy, Ct),
                })).Should().BeTrue();
                break;
            case Handoff.ManySet:
                _ = await (deadline switch
                {
                    Deadline.Instant => cache.SetManyAsync(pair, instant, policy, Ct),
                    Deadline.Duration => cache.SetManyAsync(pair, Life, policy, Ct),
                    _ => cache.SetManyAsync(pair, policy, Ct),
                });
                break;
            case Handoff.TryAdd:
                (await (deadline switch
                {
                    Deadline.Instant => cache.TryAddAsync(key, "v", instant, policy, Ct),
                    Deadline.Duration => cache.TryAddAsync(key, "v", Life, policy, Ct),
                    _ => cache.TryAddAsync(key, "v", policy, Ct),
                })).Should().BeTrue();
                break;
            case Handoff.GeneratedStore or Handoff.FencedFill or Handoff.Stamped:
                (await (deadline switch
                {
                    Deadline.Instant => cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), instant, policy, Ct),
                    Deadline.Duration => cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), Life, policy, Ct),
                    _ => cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), policy, Ct),
                })).Should().Be(handoff == Handoff.Stamped ? "old" : "v");
                break;
            case Handoff.TryFill:
                (await (deadline switch
                {
                    Deadline.Instant => cache.TryFillAsync(key, "v", instant, policy, Ct),
                    Deadline.Duration => cache.TryFillAsync(key, "v", Life, policy, Ct),
                    _ => cache.TryFillAsync(key, "v", Life, policy, Ct),
                })).Outcome.Should().Be(FillOutcome.Added);
                break;
            case Handoff.SetIfChangedAbsent or Handoff.SetIfChangedHeld:
                var change = await (deadline == Deadline.Instant
                    ? cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, instant, policy, Ct)
                    : cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, Life, policy, Ct));
                change.Outcome.Should().Be(handoff == Handoff.SetIfChangedAbsent ? ChangeOutcome.Filled : ChangeOutcome.Replaced);
                break;
            default:
                (await ((IMigrationCache)cache).WriteAsync(key, "v", instant, policy, Ct)).Should().Be(StoreOutcome.Committed);
                break;
        }
    }

    private static async Task OriginCallAsync(ICache cache, Origin origin, Deadline deadline, CacheKey key, DateTimeOffset instant)
    {
        KeyValuePair<CacheKey, string?>[] pair = [new(key, "v")];
        KeyValuePair<CacheKey, string>[] asked = [new(key, "s")];
        static Task<KeyValuePair<string, string?>[]> Batch(string[] states, CancellationToken ct) =>
            Task.FromResult(states.Select(static s => new KeyValuePair<string, string?>(s, "v")).ToArray());
        switch (origin)
        {
            case Origin.Set:
                (await (deadline switch
                {
                    Deadline.Instant => cache.SetAsync(key, "v", instant, Windowed, Ct),
                    Deadline.Duration => cache.SetAsync(key, "v", Life, Windowed, Ct),
                    _ => cache.SetAsync(key, "v", Windowed, Ct),
                })).Should().BeTrue();
                break;
            case Origin.ManySet:
                (await (deadline switch
                {
                    Deadline.Instant => cache.SetAsync(pair, instant, Windowed, Ct),
                    Deadline.Duration => cache.SetAsync(pair, Life, Windowed, Ct),
                    _ => cache.SetAsync(pair, Windowed, Ct),
                })).Should().BeTrue();
                break;
            case Origin.BatchGetOrAdd:
                _ = await (deadline switch
                {
                    Deadline.Instant => cache.GetOrAddAsync<string, string>(asked, Batch, instant, Windowed, Ct),
                    Deadline.Duration => cache.GetOrAddAsync<string, string>(asked, Batch, Life, Windowed, Ct),
                    _ => cache.GetOrAddAsync<string, string>(asked, Batch, Windowed, Ct),
                });
                break;
            case Origin.TryFill:
                (await (deadline switch
                {
                    Deadline.Instant => cache.TryFillAsync(key, "v", instant, Windowed, Ct),
                    _ => cache.TryFillAsync(key, "v", Life, Windowed, Ct),
                })).Outcome.Should().Be(FillOutcome.Added);
                break;
            case Origin.SetIfChanged:
                (await (deadline == Deadline.Instant
                    ? cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, instant, Windowed, Ct)
                    : cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, Life, Windowed, Ct))).Outcome.Should().Be(ChangeOutcome.Filled);
                break;
            case Origin.PolicyMiss:
                (await cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), Windowed, Ct)).Should().Be("v");
                break;
            case Origin.ResultMiss:
                (await cache.GetOrAddResultAsync<string>(key, static _ => Task.FromResult<string?>("v"), Windowed, Ct)).Value.Should().Be("v");
                break;
            default:
                (await cache.GetOrAddWithExpirationAsync<string>(key, static _ => Task.FromResult(new GeneratedValue<string>("v")), Windowed, Ct)).Should().Be("v");
                break;
        }
    }

    /// <summary>A key strategy that sets the UTC clock back when armed, which the entry builder runs after the layered origin took its deadline.</summary>
    private async Task DirectOrdinaryAsync(FrameWriteRig.Node node, string path, CacheKey key, int timestamps)
    {
        var policy = path is "unframed" or "off" ? new CachePolicy() : Windowed;
        _rig.Clock.Reset();

        _ = path switch
        {
            "relative" => await node.Cache.SetAsync(key, "v", Life, policy, Ct),
            "never" => await node.Cache.SetAsync(key, "v", DateTimeOffset.MaxValue, policy, Ct),
            "batch" => await node.Cache.SetAsync([new KeyValuePair<CacheKey, string?>(key, "v")], Now + Life, policy, Ct),
            _ => await node.Cache.SetAsync(key, "v", Now + Life, policy, Ct),
        };

        _rig.Clock.Timestamps.Should().Be(timestamps, "one capture at the entry of an enabled instant, one per evaluation of a framed send, and one at the call and one at the send of a send without an anchor");
    }

    private async Task PrepareLayeredAsync(ICache cache, Handoff handoff, CacheKey key, CachePolicy policy)
    {
        switch (handoff)
        {
            case Handoff.SetIfChangedHeld:
                (await cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
                break;
            case Handoff.Stamped:
                (await cache.SetAsync(key, "old", TimeSpan.FromSeconds(30), policy, Ct)).Should().BeTrue();
                _rig.Manual.Advance(TimeSpan.FromSeconds(3.5));
                break;
        }
    }

    private sealed class SteppingStrategy(FrameWriteRig rig) : ICacheKeyStrategy
    {
        private readonly DefaultCacheKeyStrategy _inner = new();

        public KeyLayout Layout => KeyLayout.Opaque;

        public bool Armed { get; set; }

        public CacheKey GetCacheKey<T>(CacheKey key)
        {
            if (Armed)
            {
                Armed = false;
                rig.Manual.StepUtc(StepBack);
            }

            return _inner.GetCacheKey<T>(key);
        }
    }
}
