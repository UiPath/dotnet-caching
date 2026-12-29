using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RedisOnlyFailSafeIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Second = TimeSpan.FromSeconds(1);
    private static readonly CachePolicy Policy = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly CacheKey _key = new($"redis-only-fallback:{Guid.NewGuid():N}");
    private readonly InvalidOperationException _failure = new("generator failed");

    public enum Replacement
    {
        Plain,
        Windowed,
        Persistent,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failing_generator_returns_the_expired_copy(bool gateClosed)
    {
        var reader = await ExpiredAsync();
        if (gateClosed)
        {
            _rig.WriteGate.Close();
        }

        (await reader.Cache.GetOrAddAsync<string>(_key, Fail, Policy, Ct)).Should().Be("old");
        _telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.fail_safe.served")
            .Which.Properties.Should().Contain("reason", "error").And.Contain("source", "redis");
    }

    [Fact]
    public async Task A_generator_that_honors_its_token_falls_back_at_its_FactoryTimeout()
    {
        var reader = await ExpiredAsync();
        var entered = Signal();
        var unfinished = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = reader.Cache.GetOrAddAsync<string>(
            _key,
            async token =>
            {
                entered.SetResult();
                return await unfinished.Task.WaitAsync(token);
            },
            WithLimits(timeout: Second),
            Ct);

        await entered.Task.WaitAsync(Ct);
        call.IsCompleted.Should().BeFalse();
        _rig.Manual.Advance(Second);

        (await call).Should().Be("old");
    }

    [Fact]
    public async Task A_generator_that_ignores_its_token_is_not_cut_short()
    {
        var reader = await ExpiredAsync();
        var entered = Signal();
        var cancelled = Signal();
        var release = Signal();
        var call = reader.Cache.GetOrAddAsync<string>(
            _key,
            async token =>
            {
                await using var registration = token.Register(() => cancelled.SetResult());
                entered.SetResult();
                await release.Task.WaitAsync(Ct);
                return "new";
            },
            WithLimits(timeout: Second),
            Ct);

        try
        {
            await entered.Task.WaitAsync(Ct);
            _rig.Manual.Advance(Second);
            await cancelled.Task.WaitAsync(Ct);
            call.IsCompleted.Should().BeFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        (await call).Should().Be("new");
    }

    [Fact]
    public async Task A_key_removed_while_the_generator_runs_is_not_served()
    {
        var reader = await ExpiredAsync();
        var writer = await NodeAsync();
        var confirmed = false;

        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            async _ =>
            {
                await writer.Cache.RemoveAsync<string>(_key, Ct);
                reader.Redis.BeforeAnchoredRead = () =>
                {
                    confirmed = true;
                    return Task.CompletedTask;
                };
                throw _failure;
            },
            Policy,
            Ct).AsTask());

        confirmed.Should().BeTrue();
    }

    [Fact]
    public async Task A_key_tombstoned_while_the_generator_runs_is_not_served()
    {
        var reader = await ExpiredAsync(tombstones: true);
        var writer = await NodeAsync(tombstones: true);
        var raw = _rig.Raw(_key.Name);

        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            async _ =>
            {
                await writer.Cache.RemoveAsync<string>(_key, Ct);
                TombstoneValue.Is(await _rig.Db.StringGetAsync(raw)).Should().BeTrue();
                throw _failure;
            },
            Policy,
            Ct).AsTask());
    }

    [Theory]
    [InlineData(Replacement.Plain)]
    [InlineData(Replacement.Windowed)]
    [InlineData(Replacement.Persistent)]
    public async Task A_value_stored_by_another_node_while_the_generator_runs_is_returned(Replacement replacement)
    {
        var reader = await ExpiredAsync();
        var raw = _rig.Raw(_key.Name);
        var value = ((IByteCodecCache)reader.Redis).Encode("new", null).ToArray();
        var deadline = DateTimeOffset.FromUnixTimeMilliseconds((_rig.Manual.GetUtcNow() + Life).ToUnixTimeMilliseconds());

        var result = await reader.Cache.GetOrAddResultAsync<string>(
            _key,
            async _ =>
            {
                await _rig.Db.StringSetAsync(
                    raw,
                    replacement == Replacement.Windowed ? EntryFrame.Write(value, deadline, FrameWriteRig.Window, null) : value,
                    replacement == Replacement.Persistent ? Expiration.Default : TimeSpan.FromMinutes(5));
                throw _failure;
            },
            Policy,
            Ct);

        result.Value.Should().Be("new");
        result.WasGenerated.Should().BeFalse();
        switch (replacement)
        {
            case Replacement.Windowed:
                result.Expiration.Should().Be(deadline);
                break;
            case Replacement.Plain:
                result.Expiration.Should().NotBeNull().And.BeOnOrBefore(_rig.Manual.GetUtcNow().AddMinutes(5));
                break;
            default:
                result.Expiration.Should().BeNull();
                break;
        }

        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
    }

    [Fact]
    public async Task A_replacement_fresh_at_the_confirm_judgment_is_returned_as_a_hit()
    {
        var reader = await ExpiredAsync();
        var raw = _rig.Raw(_key.Name);
        var value = ((IByteCodecCache)reader.Redis).Encode("new", null).ToArray();
        var deadline = DateTimeOffset.FromUnixTimeMilliseconds((_rig.Manual.GetUtcNow() + Second).ToUnixTimeMilliseconds());

        var result = await reader.Cache.GetOrAddResultAsync<string>(
            _key,
            async _ =>
            {
                await _rig.Db.StringSetAsync(raw, EntryFrame.Write(value, deadline, FrameWriteRig.Window, null), TimeSpan.FromMinutes(5));
                reader.Redis.AfterAnchoredRead = () =>
                {
                    _rig.Clock.AfterUtc = _ => _rig.Manual.Advance(Second + Second);
                    return Task.CompletedTask;
                };
                throw _failure;
            },
            Policy,
            Ct);

        result.Should().Be(new CacheResult<string>("new", deadline, false));
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
    }

    [Fact]
    public async Task Joined_callers_each_decide_under_their_own_policy()
    {
        var reader = await ExpiredAsync();
        var entered = Signal();
        var release = Signal();
        var starter = reader.Cache.GetOrAddAsync<string>(
            _key,
            async _ =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Ct);
                throw _failure;
            },
            Policy,
            Ct);
        await entered.Task.WaitAsync(Ct);
        var plain = reader.Cache.GetOrAddAsync<string>(_key, Unexpected, new CachePolicy(), Ct).AsTask();
        var shortAge = reader.Cache.GetOrAddAsync<string>(_key, Unexpected, WithLimits(maxAge: Second), Ct).AsTask();
        release.SetResult();

        await ThrowsOriginalAsync(() => plain);
        await ThrowsOriginalAsync(() => shortAge);
        (await starter).Should().Be("old");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_joined_caller_of_a_cancelled_run_generates_before_it_falls_back(bool result)
    {
        var reader = await ExpiredAsync();
        var entered = Signal();
        var release = Signal();
        var starter = reader.Cache.GetOrAddAsync<string>(
            _key,
            async _ =>
            {
                entered.SetResult();
                await release.Task.WaitAsync(Ct);
                throw CancelledSharedLoadContract.Cancelled();
            },
            new CachePolicy(),
            Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        static Task<string?> Own(CancellationToken token) => Task.FromResult<string?>("own");
        var joined = result
            ? reader.Cache.GetOrAddResultAsync<string>(_key, Own, Policy, Ct).AsTask()
            : Plain(reader.Cache.GetOrAddAsync<string>(_key, Own, Policy, Ct));
        release.SetResult();

        (await joined).Value.Should().Be("own");
        await CancelledSharedLoadContract.Throws<OperationCanceledException>(starter);
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");

        static async Task<CacheResult<string>> Plain(ValueTask<string?> call) => new(await call, null, false);
    }

    [Fact]
    public async Task A_standalone_GetOrAddResultAsync_reports_the_fallback_as_not_generated()
    {
        var reader = await ExpiredAsync();

        (await reader.Cache.GetOrAddResultAsync<string>(_key, Fail, Policy, Ct))
            .Should().Be(new CacheResult<string>("old", null, false));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_result_call_that_joined_a_plain_call_and_a_plain_call_that_joined_a_result_call_both_fall_back(bool resultStarts)
    {
        var reader = await ExpiredAsync();
        var entered = Signal();
        var release = Signal();
        var extraRuns = 0;
        Func<CancellationToken, Task<string?>> plainGenerator = resultStarts ? RejectExtraRun : Generate;
        Func<CancellationToken, Task<string?>> resultGenerator = resultStarts ? Generate : RejectExtraRun;
        ValueTask<string?> plain;
        ValueTask<CacheResult<string>> result;
        if (resultStarts)
        {
            result = reader.Cache.GetOrAddResultAsync<string>(_key, resultGenerator, Policy, Ct);
            await entered.Task.WaitAsync(Ct);
            plain = reader.Cache.GetOrAddAsync<string>(_key, plainGenerator, Policy, Ct);
        }
        else
        {
            plain = reader.Cache.GetOrAddAsync<string>(_key, plainGenerator, Policy, Ct);
            await entered.Task.WaitAsync(Ct);
            result = reader.Cache.GetOrAddResultAsync<string>(_key, resultGenerator, Policy, Ct);
        }

        release.SetResult();
        (await plain).Should().Be("old");
        (await result).Should().Be(new CacheResult<string>("old", null, false));
        extraRuns.Should().Be(0);

        Task<string?> RejectExtraRun(CancellationToken token)
        {
            Interlocked.Increment(ref extraRuns);
            return Unexpected(token);
        }

        async Task<string?> Generate(CancellationToken token)
        {
            entered.SetResult();
            await release.Task.WaitAsync(token);
            throw _failure;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetOrAddWithExpirationAsync_falls_back_to_the_expired_copy(bool stateful)
    {
        var reader = await ExpiredAsync();
        var result = stateful
            ? await reader.Cache.GetOrAddWithExpirationAsync<string, InvalidOperationException>(_key, _failure, static (failure, _) => Task.FromException<GeneratedValue<string>>(failure), Policy, Ct)
            : await reader.Cache.GetOrAddWithExpirationAsync<string>(_key, _ => Task.FromException<GeneratedValue<string>>(_failure), Policy, Ct);
        result.Should().Be("old");
    }

    [Fact]
    public async Task Without_FailSafeDistributedEnabled_the_error_reaches_the_caller()
    {
        var reader = await ExpiredAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(_key, Fail, new CachePolicy { FailSafeEnabled = true }, Ct).AsTask());
    }

    [Fact]
    public async Task With_EntryMetadataEnabled_off_the_error_reaches_the_caller()
    {
        await ExpiredAsync();
        var reader = await NodeAsync(metadata: false);
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(_key, Fail, Policy, Ct).AsTask());
    }

    [Fact]
    public async Task With_no_copy_the_error_reaches_the_caller()
    {
        var reader = await NodeAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(_key, Fail, Policy, Ct).AsTask());
    }

    [Fact]
    public async Task A_failed_confirm_read_rethrows_the_original_error()
    {
        var reader = await ExpiredAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            _ =>
            {
                reader.Redis.BeforeAnchoredRead = () => throw new ArgumentException("confirm failed");
                throw _failure;
            },
            Policy,
            Ct).AsTask());
    }

    [Fact]
    public async Task A_cancelled_call_is_not_answered_with_the_copy()
    {
        var reader = await ExpiredAsync();
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var confirmationReads = 0;
        var call = () => reader.Cache.GetOrAddAsync<string>(
            _key,
            async token =>
            {
                // Count dispatches before the read's own cancellation check can stop them.
                _rig.Pipelines.GiveUpRead = () =>
                {
                    Interlocked.Increment(ref confirmationReads);
                    return false;
                };
                await cancellation.CancelAsync();
                token.ThrowIfCancellationRequested();
                throw new OperationCanceledException(cancellation.Token);
            },
            Policy,
            cancellation.Token).AsTask();

        await call.Should().ThrowAsync<OperationCanceledException>();
        Volatile.Read(ref confirmationReads).Should().Be(0);
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
    }

    [Fact(Timeout = 15000)]
    public async Task Cancelling_during_confirmation_stops_waiting_for_the_held_reply()
    {
        var reader = await ExpiredAsync();
        var testToken = TestContext.Current.CancellationToken;
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(testToken);
        var replyHeld = Signal();
        var releaseReply = Signal();
        var call = reader.Cache.GetOrAddAsync<string>(
            _key,
            _ =>
            {
                _rig.HoldExecReply = async reply =>
                {
                    replyHeld.SetResult();
                    await releaseReply.Task;
                    return await reply;
                };
                throw _failure;
            },
            Policy,
            cancellation.Token).AsTask();

        try
        {
            await replyHeld.Task.WaitAsync(testToken);
            await cancellation.CancelAsync();
            var awaiting = () => call.WaitAsync(testToken);
            (await awaiting.Should().ThrowAsync<OperationCanceledException>())
                .Which.CancellationToken.Should().Be(cancellation.Token);
            releaseReply.Task.IsCompleted.Should().BeFalse();
            _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
        }
        finally
        {
            releaseReply.TrySetResult();
        }
    }

    [Fact]
    public async Task Every_miss_runs_the_generator_again()
    {
        var reader = await ExpiredAsync();
        var calls = 0;
        for (var i = 0; i < 2; ++i)
        {
            (await reader.Cache.GetOrAddAsync<string>(
                _key,
                _ =>
                {
                    calls++;
                    throw _failure;
                },
                Policy,
                Ct)).Should().Be("old");
        }

        calls.Should().Be(2);
    }

    [Fact]
    public async Task A_fallback_writes_nothing()
    {
        var reader = await ExpiredAsync(readScripts: true);
        var (beforeBytes, beforeTtl) = await _rig.ReadRawAsync(_key.Name);
        _rig.Log.Take();

        (await reader.Cache.GetOrAddAsync<string>(_key, Fail, Policy, Ct)).Should().Be("old");

        var (afterBytes, afterTtl) = await _rig.ReadRawAsync(_key.Name);
        afterBytes.Should().Equal(beforeBytes!);
        afterTtl.Should().NotBeNull().And.BeLessThanOrEqualTo(beforeTtl!.Value);
        var commands = _rig.Log.Take();
        // The cache sends read scripts from version 7 on, whatever else a server may accept.
        var scripted = fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7;
        var probe = scripted ? new[] { "EVAL_RO" } : ["MULTI", "GET", "PTTL", "EXEC"];
        var confirm = scripted ? new[] { "EVAL_RO" } : ["MULTI", "GET", "PTTL", "EXEC"];
        commands.Select(c => c.Command).Should().Equal([.. probe, .. confirm]);
        commands.TakeLast(scripted ? 1 : 3).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_successful_generator_replaces_the_expired_frame(bool tombstones)
    {
        var reader = await ExpiredAsync(tombstones);
        (await reader.Cache.GetOrAddAsync<string>(_key, static _ => Task.FromResult<string?>("new"), Policy, Ct)).Should().Be("new");
        (await reader.Cache.GetAsync<string>(_key, Policy, Ct)).Should().Be("new");
        _telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served");
    }

    [Fact]
    public async Task A_copy_past_the_readers_max_stale_age_is_not_served()
    {
        var reader = await ExpiredAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(_key, Fail, WithLimits(maxAge: Second), Ct).AsTask());
    }

    [Fact]
    public async Task A_UTC_step_back_between_the_confirm_read_and_the_fallback_serves_nothing_longer()
    {
        var reader = await ExpiredAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            _ =>
            {
                reader.Redis.AfterAnchoredRead = () =>
                {
                    _rig.Clock.AfterUtc = _ =>
                    {
                        _rig.Manual.StepUtc(-TimeSpan.FromHours(1));
                        _rig.Manual.Advance(Life + FrameWriteRig.Window);
                    };
                    return Task.CompletedTask;
                };
                throw _failure;
            },
            Policy,
            Ct).AsTask());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_confirmed_copy_cannot_outlive_either_the_callers_monotonic_age_or_the_writers_UTC_deadline(bool stepBack)
    {
        var reader = await ExpiredAsync();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            _ =>
            {
                reader.Redis.AfterAnchoredRead = () =>
                {
                    _rig.Clock.AfterUtc = _ =>
                    {
                        if (stepBack)
                        {
                            _rig.Manual.StepUtc(-TimeSpan.FromHours(1));
                            _rig.Manual.Advance(TimeSpan.FromSeconds(4));
                        }
                        else
                        {
                            _rig.Manual.StepUtc(FrameWriteRig.Window);
                        }
                    };
                    return Task.CompletedTask;
                };
                throw _failure;
            },
            WithLimits(maxAge: stepBack ? TimeSpan.FromSeconds(5) : TimeSpan.FromHours(2)),
            Ct).AsTask());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_copy_that_no_longer_deserializes_is_not_served(bool windowed)
    {
        var reader = await ExpiredAsync();
        var raw = _rig.Raw(_key.Name);
        var broken = windowed
            ? EntryFrame.Write("invalid JSON"u8, _rig.Manual.GetUtcNow() - Second, FrameWriteRig.Window, null)
            : "invalid JSON"u8.ToArray();
        await ThrowsOriginalAsync(() => reader.Cache.GetOrAddAsync<string>(
            _key,
            async _ =>
            {
                (await _rig.Db.StringSetAsync(raw, broken, FrameWriteRig.Window)).Should().BeTrue();
                throw _failure;
            },
            Policy,
            Ct).AsTask());

        ((byte[]?)await _rig.Db.StringGetAsync(raw)).Should().Equal(broken);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_probe_whose_reply_waited_past_the_logical_end_serves_the_value_only_as_a_fallback(bool succeeds)
    {
        var reader = await NodeAsync();
        (await reader.Cache.SetAsync(_key, "old", Policy, Ct)).Should().BeTrue();
        var raw = _rig.Raw(_key.Name);
        await _rig.Db.KeyExpireAsync(raw, FrameWriteRig.Window + Second);
        reader.Redis.AfterAnchoredRead = async () =>
        {
            reader.Redis.AfterAnchoredRead = null;
            _rig.Manual.Advance(TimeSpan.FromSeconds(3));
            // Redis's clock does not advance with the held reply on the manual clock.
            (await _rig.Db.KeyExpireAsync(raw, FrameWriteRig.Window - TimeSpan.FromSeconds(2))).Should().BeTrue();
        };
        var ran = false;

        var result = await reader.Cache.GetOrAddResultAsync<string>(
            _key,
            _ =>
            {
                ran = true;
                return succeeds ? Task.FromResult<string?>("new") : Task.FromException<string?>(_failure);
            },
            Policy,
            Ct);

        ran.Should().BeTrue();
        if (succeeds)
        {
            result.Should().Be(new CacheResult<string>("new", _rig.Manual.GetUtcNow() + Life, true));
        }
        else
        {
            result.Should().Be(new CacheResult<string>("old", null, false));
        }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static Task<string?> Unexpected(CancellationToken token) => throw new InvalidOperationException("A joined caller must share the generator.");

    private static CachePolicy WithLimits(TimeSpan? maxAge = null, TimeSpan? timeout = null) => new()
    {
        DistributedExpiration = Life,
        FactoryTimeout = timeout,
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeDistributedMaxStaleAge = FrameWriteRig.Window,
        FailSafeMaxStaleAge = maxAge,
    };

    private Task<string?> Fail(CancellationToken token) => Task.FromException<string?>(_failure);

    private async Task ThrowsOriginalAsync(Func<Task> call) =>
        (await call.Should().ThrowAsync<InvalidOperationException>()).Which.Should().BeSameAs(_failure);

    private Task<FrameWriteRig.Node> NodeAsync(bool tombstones = false, bool metadata = true, bool readScripts = false) =>
        _rig.NodeAsync(
            configure: options =>
            {
                options.RemoveTombstone = tombstones ? TimeSpan.FromMinutes(1) : null;
                options.ReadScriptsEnabled = readScripts;
            },
            metadata: metadata,
            services: collection => collection.AddSingleton<ICachingTelemetryProvider>(_telemetry));

    private async Task<FrameWriteRig.Node> ExpiredAsync(bool tombstones = false, bool readScripts = false)
    {
        var writer = await NodeAsync(tombstones);
        var reader = await NodeAsync(tombstones, readScripts: readScripts);
        (await writer.Cache.SetAsync(_key, "old", Policy, Ct)).Should().BeTrue();
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(2));
        return reader;
    }
}
