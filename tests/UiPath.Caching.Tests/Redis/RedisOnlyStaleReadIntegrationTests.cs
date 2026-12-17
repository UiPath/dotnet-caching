using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RedisOnlyStaleReadIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Past = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan RawTtl = TimeSpan.FromMinutes(5);
    private static readonly CachePolicy Policy = NewPolicy();
    private static readonly CachePolicy DistributedOnly = NewPolicy(allowStale: false);
    private static readonly string[] Transaction = ["MULTI", "GET", "PTTL", "EXEC"];

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly CacheKey _key = new($"redis-stale-read:{Guid.NewGuid():N}");

    public enum Discovery
    {
        GateOpenLive,
        GateOpenExpired,
        GateClosedLive,
        GateClosedExpired,
        ExpiresDuringDiscovery,
    }

    public enum ScriptMode
    {
        Off,
        On,
        Replica,
    }

    public static TheoryData<bool, Discovery, ScriptMode> ReadCommands
    {
        get
        {
            var rows = new TheoryData<bool, Discovery, ScriptMode>();
            foreach (var entryRead in new[] { false, true })
            {
                foreach (var discovery in Enum.GetValues<Discovery>())
                {
                    foreach (var mode in Enum.GetValues<ScriptMode>())
                    {
                        rows.Add(entryRead, discovery, mode);
                    }
                }
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private DateTimeOffset Now => _rig.Manual.GetUtcNow();

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task GetAsync_returns_the_expired_copy()
    {
        var telemetry = new RecordingTelemetryProvider();
        var node = await _rig.NodeAsync(
            defaultPolicy: Policy,
            services: s => s.AddSingleton<ICachingTelemetryProvider>(telemetry));
        (await node.Cache.SetAsync(_key, "old", Life, null, Ct)).Should().BeTrue();
        _rig.Manual.Advance(Life + Past);

        (await node.Cache.GetAsync<string>(_key, null, Ct)).Should().Be("old");

        telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.served", "a fallback's event keeps its meaning");
        var record = telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.fail_safe.stale_read").Subject;
        record.Properties.Should().Contain("source", "redis");
        record.Metrics.Should().Contain("count", 1);
    }

    [Fact]
    public async Task GetCacheEntryAsync_returns_it_found_and_stale_with_the_logical_expiration_and_the_validators()
    {
        var node = await _rig.NodeAsync();
        var expiration = Now - Past;
        var modified = DateTimeOffset.FromUnixTimeSeconds(1_700_000_000);
        await StoreAsync(node, "old", expiration, EntryValidators.From("\"v1\"", modified));

        var entry = await ReadEntryAsync(node);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("old");
        entry.Expiration.Should().Be(DateTimeOffset.FromUnixTimeMilliseconds(expiration.ToUnixTimeMilliseconds()));
        var validators = EntryValidators.Of(entry.Metadata)!;
        validators.ETag.Should().Be("\"v1\"");
        validators.LastModified.Should().Be(modified);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task Without_the_option_the_expired_copy_is_a_miss(bool metadata, bool failSafe)
    {
        var logs = new RecordedLogger();
        var node = await _rig.NodeAsync(metadata: metadata, logs: new LogProvider(logs));
        await StoreAsync(node, "old", Now - Past);
        var policy = metadata && failSafe ? DistributedOnly : NewPolicy(failSafe: failSafe);

        await AssertMissAsync(node, policy);

        logs.Records.Count(r => r.Level == LogLevel.Warning && r.Message.Contains(nameof(CachePolicy.FailSafeAllowStaleReads), StringComparison.Ordinal))
            .Should().Be(metadata ? 0 : 1, "a policy that turned fail-safe off is not warned about");
    }

    [Fact]
    public async Task A_live_value_is_a_plain_hit_and_is_not_stale()
    {
        var telemetry = new RecordingTelemetryProvider();
        var node = await _rig.NodeAsync(services: s => s.AddSingleton<ICachingTelemetryProvider>(telemetry));
        await StoreAsync(node, "live", Now + Life);

        (await node.Cache.GetAsync<string>(_key, Policy, Ct)).Should().Be("live");
        var entry = await ReadEntryAsync(node);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeFalse();
        entry.Value.Should().Be("live");
        telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.fail_safe.stale_read");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_removed_or_tombstoned_key_is_a_miss(bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? Window : null);
        var raw = await StoreAsync(node, "old", Now - Past);

        await node.Cache.RemoveAsync<string>(_key, Ct);

        var removed = await _rig.Db.StringGetAsync(raw);
        removed.IsNull.Should().Be(!tombstone);
        await AssertMissAsync(node, Policy);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_key_removed_between_the_first_read_and_the_confirm_read_is_a_miss(bool tombstone)
    {
        var node = await _rig.NodeAsync(o => o.RemoveTombstone = tombstone ? Window : null);
        var raw = await StoreAsync(node, "old", Now - Past);
        AfterFirstReply(node, async () => await node.Cache.RemoveAsync<string>(_key, Ct));

        var entry = await ReadEntryAsync(node);

        var removed = await _rig.Db.StringGetAsync(raw);
        removed.IsNull.Should().Be(!tombstone);
        entry.Found.Should().BeFalse();
        entry.IsStale.Should().BeFalse();
    }

    [Fact]
    public async Task A_key_rewritten_between_the_two_reads_is_returned_as_a_live_hit()
    {
        var node = await _rig.NodeAsync();
        var raw = await StoreAsync(node, "old", Now - Past);
        AfterFirstReply(node, async () => await _rig.Db.StringSetAsync(raw, Frame(node, "new", Now + Life), RawTtl));

        var entry = await ReadEntryAsync(node);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeFalse();
        entry.Value.Should().Be("new");
    }

    [Fact]
    public async Task The_served_copy_comes_from_the_master()
    {
        var node = await _rig.NodeAsync(o =>
        {
            o.ReadFrom = RedisReadFrom.Replica;
            o.ReadScriptsEnabled = true;
        });
        var raw = await StoreAsync(await _rig.NodeAsync(), "old", Now - Past);
        AfterFirstReply(node, async () => await _rig.Db.StringSetAsync(raw, Frame(node, "confirmed", Now - Past), RawTtl));

        (await ReadEntryAsync(node)).Value.Should().Be("confirmed");

        var log = _rig.Log.Take();
        if (fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7)
        {
            log.Select(c => c.Command).Should().Equal("EVAL_RO", "EVAL_RO");
            log[0].Should().Be(("EVAL_RO", CommandFlags.PreferReplica));
            log[1].Should().Be(("EVAL_RO", CommandFlags.DemandMaster), "the confirm read is one script on the master");
        }
        else
        {
            log.TakeLast(4).Select(c => c.Command).Should().Equal(Transaction);
            log.TakeLast(3).Should().OnlyContain(c => c.Flags == CommandFlags.DemandMaster);
        }
    }

    [Fact]
    public async Task A_copy_past_the_writers_window_is_gone()
    {
        var node = await _rig.NodeAsync();
        var raw = await StoreAsync(node, "old", Now - Past);
        _rig.Manual.Advance(Window - Past);

        await AssertMissAsync(node, Policy);

        (await _rig.Db.KeyExistsAsync(raw)).Should().BeTrue();
    }

    [Fact]
    public async Task A_copy_at_the_callers_max_stale_age_is_a_miss()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);

        await AssertMissAsync(node, NewPolicy(maxAge: Past));

        (await ReadEntryAsync(node)).IsStale.Should().BeTrue();
    }

    [Fact]
    public async Task A_copy_that_no_longer_deserializes_is_a_miss()
    {
        var node = await _rig.NodeAsync();
        var raw = await StoreAsync(node, new Dictionary<string, int> { ["n"] = 1 }, Now - Past);
        var bytes = await _rig.Db.StringGetAsync(raw);

        var entry = await node.Cache.GetCacheEntryAsync<int?>(_key, Policy, Ct);

        entry.Found.Should().BeFalse();
        entry.IsStale.Should().BeFalse();
        (await _rig.Db.StringGetAsync(raw)).Should().Be(bytes);
        Commands().Should().Equal([.. Transaction, .. Transaction]);
    }

    [Fact]
    public async Task A_reader_ahead_of_the_writer_returns_the_value_as_stale_and_never_as_fresh()
    {
        var node = await _rig.NodeAsync();
        var expiration = Now + Life;
        await StoreAsync(node, "old", expiration);
        _rig.Manual.StepUtc(Life + Past);

        var entry = await ReadEntryAsync(node);

        entry.Found.Should().BeTrue();
        entry.IsStale.Should().BeTrue();
        entry.Value.Should().Be("old");
        entry.Expiration.Should().Be(DateTimeOffset.FromUnixTimeMilliseconds(expiration.ToUnixTimeMilliseconds()));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failed_read_is_a_miss(bool confirm)
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);
        if (confirm)
        {
            AfterFirstReply(node, () =>
            {
                _rig.HoldExecReply = TimeoutReply;
                return Task.CompletedTask;
            });
        }
        else
        {
            _rig.HoldExecReply = TimeoutReply;
        }

        var entry = await ReadEntryAsync(node);

        entry.Found.Should().BeFalse();
        Commands().Should().Equal(confirm ? [.. Transaction, .. Transaction] : Transaction);
    }

    [Fact]
    public async Task A_stale_read_writes_nothing()
    {
        var node = await _rig.NodeAsync();
        var raw = await StoreAsync(node, "old", Now - Past);
        var bytes = await _rig.Db.StringGetAsync(raw);
        var ttl = await _rig.Db.KeyTimeToLiveAsync(raw);

        (await ReadEntryAsync(node)).IsStale.Should().BeTrue();

        (await _rig.Db.StringGetAsync(raw)).Should().Be(bytes);
        var after = await _rig.Db.KeyTimeToLiveAsync(raw);
        after.Should().NotBeNull();
        after!.Value.Should().BeLessThanOrEqualTo(ttl!.Value);
        Commands().Should().Equal([.. Transaction, .. Transaction]);
    }

    [Fact]
    public async Task A_batch_read_never_returns_it()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);

        var entries = await node.Cache.GetCacheEntriesAsync<string>([_key], Policy, Ct);
        var values = await node.Cache.GetAsync<string>([_key], Policy, Ct);

        entries.Should().ContainSingle().Which.Value.Found.Should().BeFalse();
        values.Should().ContainSingle().Which.Value.Should().BeNull();
    }

    [Fact]
    public async Task ContainsAsync_is_false_while_a_stale_read_returns_the_value()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);

        (await node.Cache.ContainsAsync<string>(_key, Ct)).Should().BeFalse();
        (await node.Cache.TimeToLiveAsync<string>(_key, Ct)).Should().BeNull();
        (await node.Cache.ExpireTimeAsync<string>(_key, Ct)).Should().BeNull();
        (await node.Cache.GetAsync<string>(_key, Policy, Ct)).Should().Be("old");
    }

    [Fact]
    public async Task Every_stale_read_asks_the_master_again()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);

        (await node.Cache.GetAsync<string>(_key, Policy, Ct)).Should().Be("old");
        (await ReadEntryAsync(node)).IsStale.Should().BeTrue();

        Commands().Should().Equal([.. Transaction, .. Transaction, .. Transaction, .. Transaction]);
    }

    [Theory]
    [MemberData(nameof(ReadCommands))]
    public async Task The_commands_of_a_read_under_the_option_match_the_gate_and_script_settings(bool entryRead, Discovery discovery, ScriptMode mode)
    {
        var node = await _rig.NodeAsync(o =>
        {
            o.ReadScriptsEnabled = mode != ScriptMode.Off;
            o.ReadFrom = mode == ScriptMode.Replica ? RedisReadFrom.Replica : RedisReadFrom.Master;
        });
        var initiallyExpired = discovery is Discovery.GateOpenExpired or Discovery.GateClosedExpired;
        var writer = mode == ScriptMode.Replica ? await _rig.NodeAsync() : node;
        await StoreAsync(writer, "value", Now + (initiallyExpired ? -Past : Life));
        if (discovery is Discovery.GateClosedLive or Discovery.GateClosedExpired or Discovery.ExpiresDuringDiscovery)
        {
            _rig.WriteGate.Close();
        }

        if (discovery == Discovery.ExpiresDuringDiscovery)
        {
            node.Redis.BeforeAnchoredRead = () =>
            {
                node.Redis.BeforeAnchoredRead = null;
                _rig.Manual.Advance(Life + Past);
                return Task.CompletedTask;
            };
        }

        (await ReadValueAsync(node, entryRead, Policy)).Should().Be("value");

        var scripted = mode != ScriptMode.Off && fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7;
        string[] anchored = scripted ? ["EVAL_RO"] : Transaction;
        string[] late = scripted ? ["EVAL_RO"] : ["GET", "PTTL"];
        var confirm = anchored;
        string[] expected = discovery switch
        {
            Discovery.GateOpenLive => anchored,
            Discovery.GateOpenExpired => [.. anchored, .. confirm],
            Discovery.GateClosedLive => [.. late, .. anchored],
            Discovery.GateClosedExpired => [.. late, .. confirm],
            Discovery.ExpiresDuringDiscovery => [.. late, .. anchored, .. confirm],
            _ => throw new ArgumentOutOfRangeException(nameof(discovery)),
        };
        var log = _rig.Log.Take();
        log.Select(c => c.Command).Should().Equal(expected);
        log.Should().NotContain(c => c.Command == "EXEC" && c.Flags != CommandFlags.DemandMaster);
        var scriptFlags = mode == ScriptMode.Replica ? CommandFlags.PreferReplica : CommandFlags.PreferMaster;
        var confirmed = discovery is Discovery.GateOpenExpired or Discovery.GateClosedExpired or Discovery.ExpiresDuringDiscovery;
        log.Where((c, i) => !(scripted && confirmed && i == log.Count - 1)).Should().NotContain(c => c.Command == "EVAL_RO" && c.Flags != scriptFlags);
        if (scripted && confirmed)
        {
            log[^1].Flags.Should().Be(CommandFlags.DemandMaster, "the confirm read is one script on the master");
        }
    }

    [Fact]
    public async Task A_retried_read_under_the_option_repeats_its_own_commands()
    {
        var node = await _rig.NodeAsync(services: s => s.AddSingleton<IResiliencePipelineProvider>(new RetryReadPipeline()));
        await StoreAsync(node, "old", Now - Past);
        var attempts = 0;
        node.Redis.BeforeAnchoredRead = () =>
        {
            if (++attempts is 1 or 3)
            {
                _rig.HoldExecReply = TimeoutReply;
            }

            return Task.CompletedTask;
        };

        (await ReadEntryAsync(node)).IsStale.Should().BeTrue();

        Commands().Should().Equal([.. Transaction, .. Transaction, .. Transaction, .. Transaction]);
    }

    [Fact]
    public async Task GetAsync_under_the_distributed_fail_safe_policy_alone_sends_the_anchored_transaction()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "live", Now + Life);

        (await node.Cache.GetAsync<string>(_key, DistributedOnly, Ct)).Should().Be("live");

        Commands().Should().Equal(Transaction);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_read_under_a_policy_without_the_option_sends_what_it_sent_before(bool entryRead)
    {
        var node = await _rig.NodeAsync();
        (await node.Cache.SetAsync(_key, "live", Life, null, Ct)).Should().BeTrue();
        _rig.Log.Take();

        (await ReadValueAsync(node, entryRead, new CachePolicy())).Should().Be("live");

        Commands().Should().Equal(entryRead ? ["GET", "PTTL"] : ["GET"]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task After_FailSafeAllowStaleReads_goes_off_no_read_converts_or_confirms(bool entryRead)
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);
        (await ReadValueAsync(node, entryRead, Policy)).Should().Be("old");
        _rig.Log.Take();

        (await ReadValueAsync(node, entryRead, DistributedOnly)).Should().BeNull();

        Commands().Should().Equal(Transaction);
    }

    [Fact]
    public async Task An_expired_copy_that_is_not_served_reaches_the_caller_as_a_plain_miss()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);

        var entry = await node.Cache.GetCacheEntryAsync<string>(_key, NewPolicy(maxAge: TimeSpan.FromMilliseconds(1)), Ct);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IStaleMiss>("the copy stays inside the cache");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_policy_that_turned_fail_safe_off_reads_without_a_warning(bool entryRead)
    {
        var logs = new RecordedLogger();
        var node = await _rig.NodeAsync(logs: new LogProvider(logs));
        await StoreAsync(node, "old", Now - Past);
        int Warnings() => logs.Records.Count(r => r.Level == LogLevel.Warning && r.Message.Contains(nameof(CachePolicy.FailSafeAllowStaleReads), StringComparison.Ordinal));

        (await ReadValueAsync(node, entryRead, NewPolicy(failSafe: false))).Should().BeNull();
        Warnings().Should().Be(0, "the option does nothing once fail-safe is turned off");

        (await ReadValueAsync(node, entryRead, NewPolicy(distributed: false))).Should().BeNull();
        Warnings().Should().Be(1);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task After_FailSafeDistributedEnabled_goes_off_no_read_confirms(bool entryRead, bool keepOption)
    {
        var logs = new RecordedLogger();
        var node = await _rig.NodeAsync(logs: new LogProvider(logs));
        await StoreAsync(node, "old", Now - Past);
        (await ReadValueAsync(node, entryRead, Policy)).Should().Be("old");
        _rig.Log.Take();
        var policy = NewPolicy(allowStale: keepOption, distributed: false);

        (await ReadValueAsync(node, entryRead, policy)).Should().BeNull();
        (await ReadValueAsync(node, entryRead, policy)).Should().BeNull();

        Commands().Should().Equal(entryRead ? ["GET", "PTTL", "GET", "PTTL"] : ["GET", .. Transaction, "GET", .. Transaction]);
        logs.Records.Count(r => r.Level == LogLevel.Warning && r.Message.Contains(nameof(CachePolicy.FailSafeAllowStaleReads), StringComparison.Ordinal))
            .Should().Be(keepOption ? 1 : 0);
    }

    [Fact]
    public async Task The_caller_can_cancel_while_the_confirm_reply_is_held()
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        AfterFirstReply(node, () =>
        {
            _rig.HoldExecReply = async reply =>
            {
                var committed = await reply;
                entered.SetResult();
                await release.Task;
                return committed;
            };
            return Task.CompletedTask;
        });

        var pending = node.Cache.GetCacheEntryAsync<string>(_key, Policy, cancellation.Token).AsTask();
        try
        {
            await entered.Task.WaitAsync(Ct);
            await cancellation.CancelAsync();

            var act = async () => await pending.WaitAsync(Ct);
            (await act.Should().ThrowAsync<OperationCanceledException>()).Which.CancellationToken.Should().Be(cancellation.Token);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_confirmation_cannot_outlive_the_monotonic_writer_or_caller_bound(bool callerBound)
    {
        var node = await _rig.NodeAsync();
        await StoreAsync(node, "old", Now - Past);
        var age = callerBound ? Past + Life : Window;
        AfterFirstReply(node, () =>
        {
            node.Redis.AfterAnchoredRead = () =>
            {
                _rig.Clock.AfterUtc = _ =>
                {
                    var elapsed = age - Past;
                    _rig.Manual.Advance(elapsed);
                    _rig.Manual.StepUtc(-elapsed);
                };
                return Task.CompletedTask;
            };
            return Task.CompletedTask;
        });

        var maxAge = callerBound ? age : Window + Life;
        var entry = await node.Cache.GetCacheEntryAsync<string>(_key, NewPolicy(maxAge: maxAge), Ct);
        entry.Found.Should().BeFalse();
    }

    private static CachePolicy NewPolicy(bool allowStale = true, bool distributed = true, bool failSafe = true, TimeSpan? maxAge = null) => new()
    {
        FailSafeEnabled = failSafe,
        FailSafeDistributedEnabled = distributed,
        FailSafeDistributedMaxStaleAge = Window,
        FailSafeAllowStaleReads = allowStale,
        FailSafeMaxStaleAge = maxAge,
    };

    private static void AfterFirstReply(FrameWriteRig.Node node, Func<Task> act) =>
        node.Redis.AfterAnchoredRead = () =>
        {
            node.Redis.AfterAnchoredRead = null;
            return act();
        };

    private static async Task<bool> TimeoutReply(Task<bool> reply)
    {
        await reply;
        throw new RedisTimeoutException(CommandFlags.DemandMaster, "The read reply timed out.", CommandStatus.Sent);
    }

    private static byte[] Frame<T>(FrameWriteRig.Node node, T value, DateTimeOffset expiration, EntryValidators? validators = null) =>
        EntryFrame.Write(((IByteCodecCache)node.Redis).Encode(value, null), expiration, Window, validators);

    private async Task<RedisKey> StoreAsync<T>(FrameWriteRig.Node node, T value, DateTimeOffset expiration, EntryValidators? validators = null)
    {
        (await node.Cache.SetAsync(_key, "seed", Life, null, Ct)).Should().BeTrue();
        var raw = _rig.Raw(_key.Name);
        (await _rig.Db.StringSetAsync(raw, Frame(node, value, expiration, validators), RawTtl)).Should().BeTrue();
        _rig.Log.Take();
        return raw;
    }

    private ValueTask<ICacheEntry<string?>> ReadEntryAsync(FrameWriteRig.Node node) =>
        node.Cache.GetCacheEntryAsync<string>(_key, Policy, Ct);

    private async Task<string?> ReadValueAsync(FrameWriteRig.Node node, bool entryRead, CachePolicy policy)
    {
        if (!entryRead)
        {
            return await node.Cache.GetAsync<string>(_key, policy, Ct);
        }

        var entry = await node.Cache.GetCacheEntryAsync<string>(_key, policy, Ct);
        return entry.Found ? entry.Value : null;
    }

    private async Task AssertMissAsync(FrameWriteRig.Node node, CachePolicy policy)
    {
        (await node.Cache.GetAsync<string>(_key, policy, Ct)).Should().BeNull();
        var entry = await node.Cache.GetCacheEntryAsync<string>(_key, policy, Ct);
        entry.Found.Should().BeFalse();
        entry.IsStale.Should().BeFalse();
        entry.Value.Should().BeNull();
    }

    private IEnumerable<string> Commands() => _rig.Log.Take().Select(c => c.Command);

    private sealed class LogProvider(ILogger logger) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => logger;

        public void Dispose()
        {
        }
    }

    private sealed class RetryReadPipeline : IResiliencePipelineProvider, IResiliencePipeline
    {
        public IResiliencePipeline Get(string? name) =>
            name == ResiliencePipelineNames.Read ? this : EmptyResiliencePipeline.Instance;

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
            ExecuteAsync(static (run, token) => run(token), callback, defaultValue, cancellationToken);

        public async ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            try
            {
                return await callback(state, cancellationToken);
            }
            catch (RedisTimeoutException)
            {
                return await callback(state, cancellationToken);
            }
        }
    }
}
