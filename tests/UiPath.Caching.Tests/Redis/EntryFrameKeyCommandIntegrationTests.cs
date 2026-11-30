using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// Frames are written raw, with StringSet and a TTL. Redis counts a TTL on real time while the node judges on its
// ManualTimeProvider. Holding a reply is simulated by advancing that clock.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed partial class EntryFrameKeyCommandIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private static readonly TimeSpan Window = FrameWriteRig.Window;
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan Hold = TimeSpan.FromSeconds(5);
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed();

    private readonly FrameWriteRig _rig = new(fixture);

    public enum Expired
    {
        ByFrame,
        ByTtl,
        NoTtl,
        ByFrameWithValidators,
    }

    public enum Command
    {
        Contains,
        TimeToLive,
        ExpireTime,
    }

    public enum Race
    {
        WindowedToPlain,
        PlainToWindowed,
        WindowedToWindowed,
        Removed,
        PlainToPlain,
    }

    public static TheoryData<Expired, bool> ExpiredByScripts => Cross<Expired>([.. Enum.GetValues<Expired>()]);

    public static TheoryData<Command, bool, int> UtcSteps
    {
        get
        {
            var data = new TheoryData<Command, bool, int>();
            foreach (var command in Enum.GetValues<Command>())
            {
                foreach (var scripts in new[] { false, true })
                {
                    foreach (var step in new[] { -10, 10, 0 })
                    {
                        data.Add(command, scripts, step);
                    }
                }
            }

            return data;
        }
    }

    public static TheoryData<Race, bool> Races
    {
        get
        {
            var data = new TheoryData<Race, bool>();
            foreach (var race in Enum.GetValues<Race>())
            {
                data.Add(race, false);
                data.Add(race, true);
            }

            return data;
        }
    }

    /// <summary>The entries of the vectors that are no frame but pass the three-byte test for a window.</summary>
    public static TheoryData<string, byte[]> LookAlikes
    {
        get
        {
            var data = new TheoryData<string, byte[]>();
            foreach (var row in EntryFrameVectors.GrammarCases)
            {
                var (name, bytes, valid) = (row.Data.Item1, row.Data.Item2, row.Data.Item3);
                if (!valid && bytes.Length >= 3 && EntryFrame.LooksWindowed(bytes.AsSpan(0, 3)))
                {
                    data.Add(name, bytes);
                }
            }

            return data;
        }
    }

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task TryAddAsync_over_an_expired_frame_keeps_the_anchor_of_its_instant()
    {
        var node = await NodeAsync();
        var (key, id, raw) = await SeedAsync(node);
        await StoreExpiredAsync(node, raw, Expired.ByTtl);
        var instant = Millisecond(Now + TimeSpan.FromSeconds(10));
        var lost = false;
        var stepped = false;
        _rig.OnCommand = command =>
        {
            if (stepped)
            {
                return;
            }

            if (!lost)
            {
                lost = command == "SET";
                return;
            }

            stepped = true;
            _rig.Manual.Advance(TimeSpan.FromSeconds(1));
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(-10));
        };

        (await node.Cache.TryAddAsync(key, "v", instant, Windowed, Ct)).Should().BeTrue();

        stepped.Should().BeTrue();
        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes!, out var frame).Should().BeTrue();
        frame.Expiration.ToUnixTimeMilliseconds().Should().Be(instant.ToUnixTimeMilliseconds());
        ttl.Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(9) + Window + TimeSpan.FromMilliseconds(100));
        ttl.Should().BeGreaterThan(Window);
    }

    [Theory]
    [MemberData(nameof(ExpiredByScripts))]
    public async Task TryAddAsync_adds_over_an_expired_frame(Expired how, bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, id, raw) = await SeedAsync(node);
        await StoreExpiredAsync(node, raw, how);

        (await node.Cache.TryAddAsync(key, "v", Long, Windowed, Ct)).Should().BeTrue();

        var (bytes, ttl) = await _rig.ReadRawAsync(id);
        EntryFrame.TryRead(bytes!, out var frame).Should().BeTrue();
        frame.Inner.ToArray().Should().Equal(((IByteCodecCache)node.Redis).Encode("v", null));
        ttl.Should().BeGreaterThan(Window);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TryAddAsync_loses_to_a_fresh_frame(bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, id, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "old", TimeSpan.FromSeconds(30));
        var (before, _) = await _rig.ReadRawAsync(id);

        (await node.Cache.TryAddAsync(key, "v", Long, Windowed, Ct)).Should().BeFalse();
        (await node.Cache.TryAddAsync(key, "v", Now + Long, Windowed, Ct)).Should().BeFalse();

        (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(before);
    }

    [Theory]
    [MemberData(nameof(LookAlikes))]
    public async Task TryAddAsync_loses_to_a_value_that_only_starts_like_a_frame(string name, byte[] bytes)
    {
        name.Should().NotBeNull();
        var node = await NodeAsync();
        var (key, id, raw) = await SeedAsync(node);
        await StoreAsync(raw, bytes, Long);

        (await node.Cache.TryAddAsync(key, "v", Long, Windowed, Ct)).Should().BeFalse();

        (await _rig.ReadRawAsync(id)).Bytes.Should().Equal(bytes);
    }

    [Theory]
    [MemberData(nameof(ExpiredByScripts))]
    public async Task ContainsAsync_is_false_for_an_expired_frame_and_true_for_a_fresh_one(Expired how, bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);

        await StoreFrameAsync(node, raw, "v", TimeSpan.FromSeconds(30));
        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();

        await StoreExpiredAsync(node, raw, how);
        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task ContainsAsync_whose_reply_waits_past_the_logical_end_is_false(bool scripts, bool held)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "v", TimeSpan.FromSeconds(1));
        if (held)
        {
            OnceAfterReply(node, () => _rig.Manual.Advance(Hold));
        }

        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().Be(!held);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TimeToLiveAsync_and_ExpireTimeAsync_answer_the_logical_expiration(bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "v", TimeSpan.FromSeconds(30));

        AssertLiveTtl(await node.Cache.TimeToLiveAsync<string>(key, Ct), TimeSpan.FromSeconds(30) + Slack);
        AssertLiveExpiration(await node.Cache.ExpireTimeAsync<string>(key, Ct), Now + TimeSpan.FromSeconds(30) + Slack);
    }

    [Theory]
    [MemberData(nameof(ExpiredByScripts))]
    public async Task TimeToLiveAsync_is_null_for_an_expired_frame(Expired how, bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);
        await StoreExpiredAsync(node, raw, how);

        (await node.Cache.TimeToLiveAsync<string>(key, Ct)).Should().BeNull();
        (await node.Cache.ExpireTimeAsync<string>(key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(UtcSteps))]
    public async Task The_key_commands_ignore_a_step_of_the_UTC_clock_during_their_read(Command command, bool scripts, int step)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);

        await StoreFrameAsync(node, raw, "v", TimeSpan.FromHours(1), Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () =>
        {
            _rig.Manual.Advance(Hold);
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(step));
        });
        var expired = await AskAsync(node, key, command);
        expired.Contains.Should().NotBe(true);
        expired.Left.Should().BeNull();
        expired.Expiration.Should().BeNull();

        await StoreFrameAsync(node, raw, "v", TimeSpan.FromHours(1), Window + TimeSpan.FromSeconds(10));
        OnceAfterReply(node, () =>
        {
            _rig.Manual.Advance(Hold);
            _rig.Manual.StepUtc(TimeSpan.FromSeconds(step));
        });
        var alive = await AskAsync(node, key, command);
        switch (command)
        {
            case Command.Contains:
                alive.Contains.Should().BeTrue();
                break;
            case Command.TimeToLive:
                AssertLiveTtl(alive.Left, Hold + TimeSpan.FromSeconds(1));
                break;
            default:
                AssertLiveExpiration(alive.Expiration, Now + Hold + TimeSpan.FromSeconds(1));
                break;
        }
    }

    [Theory]
    [InlineData(Command.TimeToLive, false)]
    [InlineData(Command.TimeToLive, true)]
    [InlineData(Command.ExpireTime, false)]
    [InlineData(Command.ExpireTime, true)]
    public async Task TimeToLiveAsync_of_a_windowed_frame_counts_from_before_the_send(Command command, bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "v", TimeSpan.FromHours(1), Window + TimeSpan.FromSeconds(10));
        OnceAfterReply(node, () => _rig.Manual.Advance(Hold));
        var answer = await AskAsync(node, key, command);
        if (command == Command.TimeToLive)
        {
            AssertLiveTtl(answer.Left, Hold + TimeSpan.FromSeconds(1));
        }
        else
        {
            AssertLiveExpiration(answer.Expiration, Now + Hold + TimeSpan.FromSeconds(1));
        }

        await StoreFrameAsync(node, raw, "v", TimeSpan.FromHours(1), Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () => _rig.Manual.Advance(Hold));
        var gone = await AskAsync(node, key, command);
        gone.Left.Should().BeNull();
        gone.Expiration.Should().BeNull();
    }

    [Fact]
    public async Task TimeToLiveAsync_of_a_plain_value_reads_its_three_bytes_and_its_ttl_in_one_transaction()
    {
        var node = await NodeAsync();
        var (key, _, _) = await SeedAsync(node);
        _rig.Log.Take();

        AssertLiveTtl(await node.Cache.TimeToLiveAsync<string>(key, Ct), Long + Slack);

        _rig.Log.Take().Select(c => c.Command).Should().Equal("MULTI", "StringGetRangeAsync", "PTTL", "EXEC");
    }

    [Fact]
    public async Task TimeToLiveAsync_of_a_windowed_frame_reads_value_and_ttl_in_one_transaction()
    {
        var node = await NodeAsync();
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "v", TimeSpan.FromSeconds(30));
        _rig.Log.Take();

        AssertLiveTtl(await node.Cache.TimeToLiveAsync<string>(key, Ct), TimeSpan.FromSeconds(30) + Slack);

        var log = _rig.Log.Take();
        log.Select(c => c.Command).Should().Equal("MULTI", "StringGetRangeAsync", "PTTL", "EXEC", "MULTI", "GET", "PTTL", "EXEC");
        log.Where(c => c.Command is "EXEC").Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task ContainsAsync_of_a_plain_value_takes_one_round_trip_and_reads_three_bytes()
    {
        var node = await NodeAsync();
        var (key, _, _) = await SeedAsync(node);
        _rig.Log.Take();

        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();

        _rig.Log.Take().Select(c => c.Command).Should().Equal("BATCH", "EXISTS", "StringGetRangeAsync", "Execute");
    }

    [Theory]
    [MemberData(nameof(LookAlikes))]
    public async Task ContainsAsync_and_TimeToLiveAsync_judge_a_value_that_only_starts_like_a_frame_as_a_plain_value(string name, byte[] bytes)
    {
        name.Should().NotBeNull();
        foreach (var scripts in new[] { false, true })
        {
            var node = await NodeAsync(scripts);
            var (key, _, raw) = await SeedAsync(node);
            await StoreAsync(raw, bytes, Long);

            (await node.Cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
            AssertLiveTtl(await node.Cache.TimeToLiveAsync<string>(key, Ct), Long + Slack);
        }
    }

    [Fact]
    public async Task With_read_scripts_on_the_three_commands_answer_the_same()
    {
        var off = await NodeAsync();
        var on = await NodeAsync(scripts: true);
        var states = new Func<RedisKey, Task>[]
        {
            raw => StorePlainAsync(off, raw, "p", Long),
            raw => StoreFrameAsync(off, raw, "f", TimeSpan.FromSeconds(30)),
            raw => StoreExpiredAsync(off, raw, Expired.ByFrame),
            raw => StoreExpiredAsync(off, raw, Expired.ByTtl),
            raw => Db.KeyDeleteAsync(raw),
        };
        var (key, _, raw) = await SeedAsync(off);
        foreach (var state in states)
        {
            await state(raw);
            var a = await Ask3Async(off, key);
            var b = await Ask3Async(on, key);
            b.Contains.Should().Be(a.Contains);
            if (a.Left is { } left)
            {
                AssertLiveTtl(b.Left, left + Slack);
                AssertLiveExpiration(b.Expiration, a.Expiration!.Value + Slack);
            }
            else
            {
                b.Left.Should().BeNull();
                b.Expiration.Should().BeNull();
            }
        }
    }

    [Fact]
    public async Task With_the_option_off_the_commands_send_what_they_sent_before()
    {
        var node = await NodeAsync(metadata: false, configure: o => o.AwaitRefresh = true);
        var (key, _, _) = await SeedAsync(node);
        _rig.Log.Take();

        (await node.Cache.ContainsAsync<string>(key, Ct)).Should().BeTrue();
        _rig.Log.Take().Select(c => c.Command).Should().Equal("EXISTS");

        AssertLiveTtl(await node.Cache.TimeToLiveAsync<string>(key, Ct), Long + Slack);
        _rig.Log.Take().Select(c => c.Command).Should().Equal("PTTL");

        (await node.Cache.TryAddAsync(key, "v", Long, null, Ct)).Should().BeFalse();
        _rig.Log.Take().Select(c => c.Command).Should().Equal("SET");

        (await node.Cache.RefreshAsync<string>(key, Long, null, Ct)).Should().BeTrue();
        _rig.Log.Take().Select(c => c.Command).Should().Equal("KeyExpireAsync");
    }

    // A key read that may not run GETRANGE raises, so the call takes the fallback or fails; an expired frame is never a plain key.
    [Theory]
    [InlineData(Command.Contains)]
    [InlineData(Command.TimeToLive)]
    [InlineData(Command.ExpireTime)]
    public async Task A_key_read_refused_GETRANGE_never_answers_an_expired_frame_as_a_plain_key(Command command)
    {
        Assert.SkipUnless(fixture.SupportsEvalRo && fixture.ServerVersion.Major >= 7, "The read script needs EVAL_RO and PEXPIRETIME.");
        var node = await _rig.NodeAsync(o => o.ReadScriptsEnabled = true, user: static _ => "-getrange");
        var (key, _, raw) = await SeedAsync(node);
        await StoreExpiredAsync(node, raw, Expired.ByFrame);

        var (contains, left, expiration) = await AskAsync(node, key, command);

        contains.Should().NotBe(true, "the frame's logical expiration has passed");
        left.Should().BeNull();
        expiration.Should().BeNull();
    }

    // The anchored read of the second step that the read pipeline gave up on answers nothing about the key, so the call fails and says so.
    [Theory]
    [InlineData(Command.TimeToLive)]
    [InlineData(Command.ExpireTime)]
    public async Task A_second_step_the_read_pipeline_gave_up_on_is_a_failure_and_no_missing_key(Command command)
    {
        var logs = new FailureLogs();
        var node = await _rig.NodeAsync(logs: logs);
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "v", TimeSpan.FromSeconds(30));
        var firstStep = false;
        _rig.OnCommand = name => firstStep |= name == "EXEC";
        _rig.Pipelines.GiveUpRead = () => firstStep;

        var (_, left, expiration) = await AskAsync(node, key, command);

        _rig.Pipelines.GiveUpRead = null;
        _rig.OnCommand = null;
        firstStep.Should().BeTrue("the first step ran its transaction");
        left.Should().BeNull();
        expiration.Should().BeNull();
        logs.Failures.Should().ContainSingle("a read that was not answered is a failure");
    }

    private static void AssertLiveTtl(TimeSpan? ttl, TimeSpan maximum) =>
        ttl.Should().BeLessThanOrEqualTo(maximum).And.BeGreaterThan(TimeSpan.Zero);

    private void AssertLiveExpiration(DateTimeOffset? expiration, DateTimeOffset maximum) =>
        expiration.Should().BeOnOrBefore(maximum).And.BeAfter(Now);
}
