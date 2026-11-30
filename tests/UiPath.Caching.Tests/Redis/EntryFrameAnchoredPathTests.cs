using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Every anchored path of the layered cache over Redis. The UTC clock steps back 10 seconds right before the Redis send: a deadline
// that reached the tier with its anchor keeps at most its life plus the window, where one without it would gain the 10 seconds of the step.
// Redis counts its TTL on real time, so the TTL is bounded from above only.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryFrameAnchoredPathTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed(distributed: Life);
    private static readonly CachePolicy Background = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window, DistributedExpiration = Life, BackgroundDistributedWrite = true };
    private static readonly CachePolicy Plain = new() { DistributedExpiration = Life };
    private static readonly CachePolicy Locked = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window, DistributedExpiration = Life, Lock = new LockProfile { DistributedLockEnabled = true } };

    private readonly FrameWriteRig _rig = new(fixture);
    private int _stepped;

    public enum Call
    {
        SetInstant,
        SetSpan,
        ManySetInstant,
        ManySetSpan,
        TryAddInstant,
        TryAddSpan,
        TryFillInstant,
        TryFillSpan,
        SetIfChangedInstant,
        SetIfChangedSpan,
        GetOrAddInstant,
        GetOrAddSpan,
        GetOrAddStateInstant,
        GetOrAddPolicy,
        GetOrAddLocked,
        ResultInstant,
        ResultSpan,
        ResultPolicy,
        WithExpiration,
        BatchInstant,
        BatchSpan,
        BatchArgumentInstant,
        BatchPolicy,
        BatchLocked,
        GetOrAddStateHit,
        GetOrAddStateSpan,
        ResultStateSpan,
        BatchArgumentSpan,
        BatchArgumentPolicy,
        ResultStateInstant,
        ResultStateHit,
        WithExpirationState,
        WithExpirationLocked,
        GetOrAddPlain,
        WithExpirationPlain,
        BackgroundSet,
        BackgroundGetOrAdd,
    }

    public enum SpanCall
    {
        GetOrAddSpan,
        GetOrAddInstant,
        StateSpan,
        StateInstant,
        ResultSpan,
        ResultInstant,
        ResultStateSpan,
        ResultStateInstant,
    }

    public static TheoryData<Call> Calls => [.. Enum.GetValues<Call>()];

    public static TheoryData<SpanCall> SpanCalls => [.. Enum.GetValues<SpanCall>()];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    // A layered path that hands the tier no anchor stores a TTL 10 seconds longer.
    [Theory]
    [MemberData(nameof(Calls))]
    public async Task Each_anchored_path_hands_the_deadline_and_its_anchor_to_the_Redis_tier(Call call)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}a:{id}";
        var deadline = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            StepOnce();
            return Task.CompletedTask;
        };

        await RunAsync(node, call, key, deadline);
        await SettledAsync(node);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        if (call is Call.GetOrAddPlain or Call.WithExpirationPlain)
        {
            // A bare value counts its deadline on the node's clock, an accepted limit: the step back may add its 10 seconds.
            EntryFrame.TryRead(bytes, out _).Should().BeFalse("a policy with no window writes bare bytes");
            ttl!.Value.Should().BeLessThanOrEqualTo(Life + TimeSpan.FromSeconds(10));
            return;
        }

        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue("the value is stored in a frame");
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(deadline.ToUnixTimeMilliseconds(), "the frame expiration is the deadline made at the origin");
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window, "the anchor of the origin reached the tier, so the step back added no life");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_conditional_refresh_miss_keeps_the_anchor_from_before_the_generator(bool confirm)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}conditional_refresh:{id}";
        if (confirm)
        {
            await node.Layered.GetOrAddAsync<string, int>(key, 0, static (_, context, _) => Task.FromResult(context.Modified("v", etag: "v1")), Windowed, Ct);
            _rig.Manual.Advance(Life + TimeSpan.FromSeconds(10));
        }

        var deadline = Now + Life;
        var elapsed = TimeSpan.FromSeconds(1);

        var value = await node.Layered.GetOrAddAsync<string, int>(
            key,
            0,
            (_, context, _) =>
            {
                _rig.Manual.Advance(elapsed);
                StepOnce();
                return Task.FromResult(confirm ? context.NotModified() : context.Modified("v", etag: "v1"));
            },
            Windowed,
            Ct);

        value.Should().Be("v");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(deadline.ToUnixTimeMilliseconds());
        ttl!.Value.Should().BeLessThanOrEqualTo(Life - elapsed + Window);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_elapsed_caller_deadline_is_rejected_even_if_UTC_steps_back(bool generated)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}elapsed:{id}";
        var deadline = Now;
        _rig.Clock.AfterTimestamp = () => _rig.Clock.AfterUtc = _ => StepOnce();

        Func<Task> write = generated
            ? () => node.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), deadline, Windowed, Ct).AsTask()
            : () => node.Layered.SetAsync(key, "v", deadline, Windowed, Ct).AsTask();

        var exception = await write.Should().ThrowAsync<ArgumentOutOfRangeException>();
        exception.Which.ParamName.Should().Be("expiration");
        exception.Which.ActualValue.Should().Be(deadline);
    }

    [Theory]
    [MemberData(nameof(SpanCalls))]
    public async Task The_span_key_calls_hand_their_anchor_to_the_Redis_tier(SpanCall call)
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        var name = $"{{p}}s:{id}";
        var deadline = Now + Life;

        (await SpanAsync((MultilayerCache)node.Layered, call, name, deadline)).Should().Be("v");

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(deadline.ToUnixTimeMilliseconds());
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window, "the step inside the generator came after the layered origin took the anchor");
    }

    // The framed add of a caller's instant evaluates its anchor at each attempt, the one over the tombstone included.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_framed_add_over_a_tombstone_keeps_the_anchor_of_its_deadline(bool instant)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = TimeSpan.FromSeconds(30));
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}t:{id}";
        (await node.Cache.SetAsync(key, "old", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        (await node.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        var deadline = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
            return Task.CompletedTask;
        };

        var added = instant ? await node.Cache.TryAddAsync(key, "v", deadline, Windowed, Ct) : await node.Cache.TryAddAsync(key, "v", Life, Windowed, Ct);

        added.Should().BeTrue("a removed key is absent");
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window);
        if (instant)
        {
            frame.Expiration.ToUnixTimeMilliseconds().Should().Be(deadline.ToUnixTimeMilliseconds());
        }
    }

    [Fact]
    public async Task A_snapshot_read_of_a_windowed_frame_is_anchored_on_the_master()
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}r:{id}";
        (await node.Cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
        _rig.Log.Take();

        var snapshot = await ((IMigrationCache)node.Redis).ReadSnapshotAsync<string>(key, Windowed, Ct);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Found);
        snapshot.Entry!.Value.Should().Be("v");
        _rig.Log.Take().Select(c => c.Command).Should().Equal("MULTI", "GET", "PTTL", "EXEC");
    }

    // The fresh deadline takes its anchor after the generator, and the write hands it to the tier.
    [Fact]
    public async Task A_batch_rehydrate_hands_the_anchor_of_its_fresh_deadline_to_the_Redis_tier()
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}h:{id}";
        KeyValuePair<CacheKey, string>[] entries = [new(key, "s")];
        var policy = new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeDistributedMaxStaleAge = Window,
            DistributedExpiration = Life,
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.1, BaseCooldown = TimeSpan.FromSeconds(1), MaxCooldown = TimeSpan.FromMinutes(1), TimeoutFraction = 0.5, Name = "batch" },
        };

        // A generator that does not step: the step goes between the fresh deadline and the send.
        static Task<KeyValuePair<string, string?>[]> Unstepped(string[] states, CancellationToken _) => Task.FromResult(states.Select(s => new KeyValuePair<string, string?>(s, "v")).ToArray());
        (await node.Layered.GetOrAddAsync<string, string>(entries, Unstepped, policy, Ct))[0].Value.Should().Be("v");
        _rig.Manual.Advance(Life - TimeSpan.FromSeconds(1));
        var start = Now;
        var landed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _rig.Pipelines.BeforeWrite = () =>
        {
            StepOnce();
            return Task.CompletedTask;
        };
        _rig.Pipelines.AfterWrite = () =>
        {
            landed.TrySetResult();
            return Task.CompletedTask;
        };

        (await node.Layered.GetOrAddAsync<string, string>(entries, Unstepped, policy, Ct))[0].Value.Should().Be("v", "the local copy answers and the rehydrate runs behind it");
        await landed.Task.WaitAsync(Ct);

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.Expiration.Should().BeAfter(start, "the rehydrate wrote its fresh value");
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window, "the fresh deadline reached the tier with its anchor, so the step back added no life");
    }

    // The heal of a stored value that no serializer reads, on the anchored path.
    [Fact]
    public async Task A_fill_over_unreadable_bytes_heals_them_with_the_anchor_of_its_deadline()
    {
        var node = await _rig.NodeAsync();
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"{{p}}u:{id}";
        (await node.Cache.SetAsync(key, "seed", TimeSpan.FromMinutes(5), null, Ct)).Should().BeTrue();
        await _rig.Db.StringSetAsync(_rig.Raw(id), new byte[] { 0x10, 1, 2, 3 }, TimeSpan.FromMinutes(5));
        var deadline = Now + Life;
        _rig.Pipelines.BeforeWrite = () =>
        {
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
            return Task.CompletedTask;
        };

        (await node.Layered.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("v"), deadline, Windowed, Ct)).Should().Be("v");

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue("the unreadable bytes are replaced by a frame");
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(deadline.ToUnixTimeMilliseconds());
        ttl!.Value.Should().BeLessThanOrEqualTo(Life + Window);
    }

    // The step stays in the pipeline here: the anchor of a generated instant is taken when the generator returns it. With no instant the
    // store takes the policy deadline and the anchor the call made for it.
    private static Task<GeneratedValue<string>> Generated(DateTimeOffset? deadline) => Task.FromResult(new GeneratedValue<string>("v") { Expiration = deadline });

    /// <summary>Waits, by condition and not by time, until the layered cache has no background write left.</summary>
    private static async Task SettledAsync(FrameWriteRig.Node node)
    {
        var cache = (MultilayerCache)node.Layered;
        for (var i = 0; i < 100_000 && cache.RunsInFlight > 0; i++)
        {
            await Task.Yield();
        }

        cache.RunsInFlight.Should().Be(0, "every background write ended");
    }

    /// <summary>Steps the UTC clock back 10 seconds, once: inside a generator, after the layered cache made its deadline and before the Redis call, or else right before the send.</summary>
    private void StepOnce()
    {
        if (Interlocked.Exchange(ref _stepped, 1) == 0)
        {
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
        }
    }

    private Task<string?> Value(CancellationToken token)
    {
        StepOnce();
        return Task.FromResult<string?>("v");
    }

    private Task<KeyValuePair<string, string?>[]> Batch(string[] states, CancellationToken token)
    {
        StepOnce();
        return Task.FromResult(states.Select(s => new KeyValuePair<string, string?>(s, "v")).ToArray());
    }

    private async Task<string?> SpanAsync(MultilayerCache cache, SpanCall call, string name, DateTimeOffset deadline) => call switch
    {
        SpanCall.GetOrAddSpan => await cache.GetOrAddAsync<string>(name.ToCharArray(), Value, Life, Windowed, Ct),
        SpanCall.GetOrAddInstant => await cache.GetOrAddAsync<string>(name.ToCharArray(), Value, deadline, Windowed, Ct),
        SpanCall.StateSpan => await cache.GetOrAddAsync<string, int>(name.ToCharArray(), 1, (_, ct) => Value(ct), Life, Windowed, Ct),
        SpanCall.StateInstant => await cache.GetOrAddAsync<string, int>(name.ToCharArray(), 1, (_, ct) => Value(ct), deadline, Windowed, Ct),
        SpanCall.ResultSpan => (await cache.GetOrAddResultAsync<string>(name.ToCharArray(), Value, Life, Windowed, Ct)).Value,
        SpanCall.ResultInstant => (await cache.GetOrAddResultAsync<string>(name.ToCharArray(), Value, deadline, Windowed, Ct)).Value,
        SpanCall.ResultStateSpan => (await cache.GetOrAddResultAsync<string, int>(name.ToCharArray(), 1, (_, ct) => Value(ct), Life, Windowed, Ct)).Value,
        _ => (await cache.GetOrAddResultAsync<string, int>(name.ToCharArray(), 1, (_, ct) => Value(ct), deadline, Windowed, Ct)).Value,
    };

    private async Task RunAsync(FrameWriteRig.Node node, Call call, CacheKey key, DateTimeOffset deadline)
    {
        var cache = node.Layered;
        KeyValuePair<CacheKey, string?>[] pairs = [new(key, "v")];
        KeyValuePair<CacheKey, string>[] entries = [new(key, "s")];
        switch (call)
        {
            case Call.SetInstant:
                (await cache.SetAsync(key, "v", deadline, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.SetSpan:
                (await cache.SetAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.ManySetInstant:
                (await cache.SetAsync(pairs, deadline, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.ManySetSpan:
                (await cache.SetAsync(pairs, Life, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.TryAddInstant:
                (await cache.TryAddAsync(key, "v", deadline, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.TryAddSpan:
                (await cache.TryAddAsync(key, "v", Life, Windowed, Ct)).Should().BeTrue();
                break;
            case Call.TryFillInstant:
                (await cache.TryFillAsync(key, "v", deadline, Windowed, Ct)).Outcome.Should().Be(FillOutcome.Added);
                break;
            case Call.TryFillSpan:
                (await cache.TryFillAsync(key, "v", Life, Windowed, Ct)).Outcome.Should().Be(FillOutcome.Added);
                break;
            case Call.SetIfChangedInstant:
                (await cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, deadline, Windowed, Ct)).Outcome.Should().Be(ChangeOutcome.Filled);
                break;
            case Call.SetIfChangedSpan:
                (await cache.SetIfChangedAsync(key, "v", StringComparer.Ordinal, Life, Windowed, Ct)).Outcome.Should().Be(ChangeOutcome.Filled);
                break;
            case Call.GetOrAddInstant:
                (await cache.GetOrAddAsync<string>(key, Value, deadline, Windowed, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddSpan:
                (await cache.GetOrAddAsync<string>(key, Value, Life, Windowed, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddStateInstant:
                (await cache.GetOrAddAsync<string, int>(key, 1, (_, ct) => Value(ct), deadline, Windowed, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddPolicy:
                (await cache.GetOrAddAsync<string>(key, Value, Windowed, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddLocked:
                (await cache.GetOrAddAsync<string>(key, Value, deadline, Locked, Ct)).Should().Be("v");
                break;
            case Call.ResultInstant:
                (await cache.GetOrAddResultAsync<string>(key, Value, deadline, Windowed, Ct)).Value.Should().Be("v");
                break;
            case Call.ResultSpan:
                (await cache.GetOrAddResultAsync<string>(key, Value, Life, Windowed, Ct)).Value.Should().Be("v");
                break;
            case Call.ResultPolicy:
                (await cache.GetOrAddResultAsync<string>(key, Value, Windowed, Ct)).Value.Should().Be("v");
                break;
            case Call.WithExpiration:
                (await cache.GetOrAddWithExpirationAsync(key, _ => Task.FromResult(new GeneratedValue<string>("v") { Expiration = deadline }), Windowed, Ct)).Should().Be("v");
                break;
            case Call.BatchInstant:
                (await cache.GetOrAddAsync<string, string>(entries, Batch, deadline, Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.BatchSpan:
                (await cache.GetOrAddAsync<string, string>(entries, Batch, Life, Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.BatchArgumentInstant:
                (await cache.GetOrAddAsync<string, string, int>(entries, 1, (_, states, ct) => Batch(states, ct), deadline, Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.BatchPolicy:
                (await cache.GetOrAddAsync<string, string>(entries, Batch, Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.BatchLocked:
                (await cache.GetOrAddAsync<string, string>(entries, Batch, deadline, Locked, Ct))[0].Value.Should().Be("v");
                break;
            case Call.GetOrAddStateHit:
                (await cache.GetOrAddAsync<string, int>(key, 1, (_, ct) => Value(ct), deadline, Windowed, Ct)).Should().Be("v");
                (await cache.GetOrAddAsync<string, int>(key, 1, (_, _) => throw new InvalidOperationException("a local hit runs no generator"), deadline, Windowed, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddStateSpan:
                (await cache.GetOrAddAsync<string, int>(key, 1, (_, ct) => Value(ct), Life, Windowed, Ct)).Should().Be("v");
                break;
            case Call.ResultStateSpan:
                (await ((MultilayerCache)cache).GetOrAddResultAsync<string, int>(key, 1, (_, ct) => Value(ct), Life, Windowed, Ct)).WasGenerated.Should().BeTrue();
                break;
            case Call.BatchArgumentSpan:
                (await cache.GetOrAddAsync<string, string, int>(entries, 1, (_, states, ct) => Batch(states, ct), Life, Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.BatchArgumentPolicy:
                (await cache.GetOrAddAsync<string, string, int>(entries, 1, (_, states, ct) => Batch(states, ct), Windowed, Ct))[0].Value.Should().Be("v");
                break;
            case Call.ResultStateInstant:
                (await ((MultilayerCache)cache).GetOrAddResultAsync<string, int>(key, 1, (_, ct) => Value(ct), deadline, Windowed, Ct)).WasGenerated.Should().BeTrue();
                break;
            case Call.ResultStateHit:
                (await ((MultilayerCache)cache).GetOrAddResultAsync<string, int>(key, 1, (_, ct) => Value(ct), deadline, Windowed, Ct)).WasGenerated.Should().BeTrue();
                (await ((MultilayerCache)cache).GetOrAddResultAsync<string, int>(key, 1, (_, _) => throw new InvalidOperationException("a local hit runs no generator"), deadline, Windowed, Ct)).WasGenerated.Should().BeFalse();
                break;
            case Call.WithExpirationState:
                (await ((MultilayerCache)cache).GetOrAddWithExpirationAsync<string, int>(key, 1, (_, ct) => Generated(null), Windowed, Ct)).Should().Be("v");
                break;
            case Call.WithExpirationLocked:
                (await cache.GetOrAddWithExpirationAsync(key, _ => Generated(null), Locked, Ct)).Should().Be("v");
                break;
            case Call.GetOrAddPlain:
                (await cache.GetOrAddAsync<string>(key, Value, deadline, Plain, Ct)).Should().Be("v");
                break;
            case Call.WithExpirationPlain:
                (await cache.GetOrAddWithExpirationAsync(key, _ => Generated(deadline), Plain, Ct)).Should().Be("v");
                break;
            case Call.BackgroundSet:
                (await cache.SetAsync(key, "v", deadline, Background, Ct)).Should().BeTrue();
                break;
            default:
                (await cache.GetOrAddAsync<string>(key, Value, deadline, Background, Ct)).Should().Be("v");
                break;
        }
    }
}
