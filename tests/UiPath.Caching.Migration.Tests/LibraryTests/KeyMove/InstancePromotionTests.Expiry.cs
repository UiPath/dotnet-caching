using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    // Two PTTL reads in one script can straddle a millisecond on Redis 6.2, where time does not stand still in a script.
    private const long PttlReadSlack = 1;

    [Fact]
    public async Task A_value_whose_deadline_passes_in_transfer_is_not_published()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "late";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // The capture happened a day before the snapshot on the publishing server's clock: the value's remaining hour ran out in transfer.
        var cut = At(kit.RawDst, CaptureStep, reply: captured => ShiftCapture(captured, TimeSpan.FromDays(-1)));

        (await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Expired);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().Be(0);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_backward_clock_step_on_the_publisher_never_lengthens_the_life(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "stepped";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // The publishing server's clock steps a day back between CAP and PUB, or a failover hands the publish to a primary whose clock is a day behind:
        // either reads as a capture a day in the publisher's future. No deadline on that clock is safe, so the unit publishes nothing.
        var witness = Witness(kit, dst: ReadCapture(kit.RawDst, new Readings(), TimeSpan.FromDays(1)));

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().Be(0);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");

        // A later unit captures on the clock as it now reads, and its copy expires by its own capture plus the life.
        var readings = new Readings();
        (await Witness(kit, ReadLife(kit.RawSrc, readings), ReadCapture(kit.RawDst, readings)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(InstancePromotionOutcome.Moved);
        (await ExpiryOffsetAsync(kit.RawDst, N(kit, logical), readings.CapturedAt + readings.Life)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_target_clock_ahead_of_the_source_changes_no_deadline(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "target-ahead";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // The source's clock reads two hours behind the target's, so the source's absolute expiry is already past on the target's clock.
        // The deadline is the capture plus the life, both on the target's clock, so the copy keeps its full life.
        var readings = new Readings();
        var src = ReadLife(SourceClockBehind(kit.RawSrc, TimeSpan.FromHours(2)), readings);

        (await Witness(kit, src, ReadCapture(kit.RawDst, readings)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await ExpiryOffsetAsync(kit.RawDst, N(kit, logical), readings.CapturedAt + readings.Life)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_step_of_the_promoters_wall_clock_changes_no_deadline(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "wall-step";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var src = InterceptingProxy.Wrap(kit.RawSrc, (method, _) =>
        {
            if (method.Name is nameof(IDatabase.ScriptEvaluateAsync) or nameof(IDatabase.CreateTransaction))
            {
                kit.Time.JumpWall(TimeSpan.FromHours(-1));
            }

            return InterceptingProxy.Proceed;
        });
        var readings = new Readings();

        (await Witness(kit, ReadLife(src, readings), ReadCapture(kit.RawDst, readings)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(InstancePromotionOutcome.Moved);

        // The deadline is the capture on the publishing server plus the life read with the value: the promoter's wall clock takes no part.
        (await ExpiryOffsetAsync(kit.RawDst, N(kit, logical), readings.CapturedAt + readings.Life)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_snapshot_past_its_bound_on_the_injected_clock_is_abandoned(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "slow";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var options = Options(kit);
        var src = InterceptingProxy.Wrap(kit.RawSrc, (method, _) =>
        {
            if (method.Name is nameof(IDatabase.ScriptEvaluateAsync) or nameof(IDatabase.CreateTransaction))
            {
                kit.Time.Advance(options.CaptureToSnapshotMax + TimeSpan.FromMilliseconds(1));
            }

            return InterceptingProxy.Proceed;
        });

        (await Witness(kit, src: src).PromoteAsync(kit.Group, logical, state, options, Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_nonexpiring_value_is_published_without_a_life_and_replaces_an_older_life(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "forever";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1");
        if (reverse)
        {
            // A reverse publish overwrites an older copy of L, and its life with it.
            await kit.RawSrc.StringSetAsync(L(kit, logical), "older", TimeSpan.FromHours(1));
        }

        (await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        var data = Records(kit, target, logical).Effect.Data;
        (await Raw(kit, target).StringGetAsync(data)).Should().Be((RedisValue)"v1");
        (await Raw(kit, target).KeyTimeToLiveAsync(data)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Promotion_records_outlive_the_value_and_the_fence_keeps_its_own_life(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "records";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var options = Options(kit);
        var readings = new Readings();

        (await Witness(kit, dst: ReadCapture(kit.RawDst, readings)).PromoteAsync(kit.Group, logical, state, options, Ct)).Should().Be(InstancePromotionOutcome.Moved);

        var dst = Records(kit, RecordSide.Dst, logical);
        var src = Records(kit, RecordSide.Src, logical);
        (await kit.RawDst.KeyTimeToLiveAsync(dst.Effect.Data)).Should().NotBeNull();

        // The publish leaves a fence with a full life of its own, set after the capture.
        (await kit.RawDst.KeyTimeToLiveAsync(dst.Effect.Fence)).Should().NotBeNull();
        (await ExpiryOffsetAsync(kit.RawDst, dst.Effect.Fence, readings.CapturedAt + options.FenceTtlMilliseconds)).Should().BeGreaterThanOrEqualTo(-PttlReadSlack);
        foreach (var (db, key) in new[] { (kit.RawDst, dst.Effect.Tokens), (kit.RawDst, dst.PeerWitnesses), (kit.RawSrc, src.Effect.Tokens), (kit.RawSrc, src.PeerWitnesses) })
        {
            (await db.KeyExistsAsync(key)).Should().BeTrue();
            (await db.KeyTimeToLiveAsync(key)).Should().BeNull();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_published_value_never_lands_without_its_life_when_a_separate_expiry_command_fails(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "no-expiry-command";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // A publisher whose server refuses every expiry command: a value set by one command and expired by a second one would stay forever.
        // The watched publish also sets a life relative to the server clock, so a deadline that passes before EXEC never expires the value at once.
        var user = "promo" + kit.LibraryPrefix.TrimEnd(':');
        var admin = kit.DstMux.GetServer(kit.DstMux.GetEndPoints()[0]);
        await admin.ExecuteAsync("ACL", "SETUSER", user, "on", "nopass", "~*", "&*", "+@all", "-pexpireat", "-pexpire", "-expireat", "-expire");
        try
        {
            await using var restricted = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Dst},user={user},password=any");
            var readings = new Readings();
            var witness = Witness(kit, ReadLife(kit.RawSrc, readings), ReadCapture(restricted.GetDatabase(), readings));

            (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

            (await ExpiryOffsetAsync(kit.RawDst, N(kit, logical), readings.CapturedAt + readings.Life)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        }
        finally
        {
            await admin.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_watched_publish_whose_deadline_passes_before_exec_changes_nothing(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: false, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "late-exec";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var to = Records(kit, target, logical).Effect;
        await Raw(kit, source).StringSetAsync(Records(kit, source, logical).Effect.Data, "v1", TimeSpan.FromHours(1));
        if (reverse)
        {
            await kit.RawSrc.StringSetAsync(L(kit, logical), "older", TimeSpan.FromHours(2));
        }

        var twin = await ExpiryTwinAsync(Raw(kit, target), to.Data);

        // The deadline passes before EXEC: the deadline key the attempt watches expires, as a delete shows without waiting.
        var mux = target == RecordSide.Src ? kit.SrcMux : kit.DstMux;
        var cut = AtCall(Raw(kit, target), PublishCall, before: async () =>
        {
            var server = mux.GetServer(mux.GetEndPoints()[0]);
            await foreach (var key in server.KeysAsync(pattern: "*publish-deadline*"))
            {
                await mux.GetDatabase().KeyDeleteAsync(key);
            }
        });
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        (await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Expired);

        (await Raw(kit, target).StringGetAsync(to.Data)).Should().Be(reverse ? (RedisValue)"older" : RedisValue.Null);
        if (reverse)
        {
            (await ExpiryGapAsync(Raw(kit, target), to.Data, twin)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        }

        (await Raw(kit, target).SetLengthAsync(to.Tokens)).Should().Be(0);
        (await Raw(kit, source).StringGetAsync(Records(kit, source, logical).Effect.Data)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task A_server_before_absolute_expiry_without_scripts_publishes_no_life(bool reverse, bool expiring)
    {
        await using var kit = await OpenAsync(scripts: false, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "old-server";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var to = Records(kit, target, logical).Effect;
        var data = Records(kit, source, logical).Effect.Data;
        if (expiring)
        {
            await Raw(kit, source).StringSetAsync(data, "v1", TimeSpan.FromHours(1));
        }
        else
        {
            await Raw(kit, source).StringSetAsync(data, "v1");
        }

        var witness = new InstanceWitness(kit.Placement, Scripts, kit.Generations, kit.Time);

        // Before 6.2 a watched publish could only take a life measured from a clock read, which a late EXEC would lengthen.
        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(expiring ? InstancePromotionOutcome.ExpiryUnsupported : InstancePromotionOutcome.Moved);

        (await Raw(kit, target).StringGetAsync(to.Data)).Should().Be(expiring ? RedisValue.Null : (RedisValue)"v1");
        (await Raw(kit, target).SetLengthAsync(to.Tokens)).Should().Be(expiring ? 0 : 1);

        MoveScripts Scripts(RecordSide side)
        {
            if (side == target)
            {
                return new MoveScripts(Raw(kit, side), useScripts: false, new Version(6, 0, 9), allowFallback: false);
            }

            return side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        }
    }

    // How far the expiry of a key lies from an absolute deadline, against a reference key set to expire at that deadline. No clock is read.
    private static async Task<long> ExpiryOffsetAsync(IDatabase database, RedisKey key, long deadline) =>
        (long)await database.ScriptEvaluateAsync(
            "redis.call('SET', KEYS[2], '1', 'PXAT', ARGV[1]) local gap = redis.call('PTTL', KEYS[1]) - redis.call('PTTL', KEYS[2]) redis.call('DEL', KEYS[2]) return gap",
            [key, key.Append(":expiry-reference")],
            [deadline]);

    // A key that expires with another one, so a later read can tell whether that expiry moved. No clock is read.
    private static async Task<RedisKey> ExpiryTwinAsync(IDatabase database, RedisKey key)
    {
        var twin = key.Append(":expiry-twin");
        await database.ScriptEvaluateAsync("local p = redis.call('PTTL', KEYS[1]) if p > 0 then redis.call('SET', KEYS[2], '1', 'PX', p) end return p", [key, twin]);
        return twin;
    }

    private static async Task<long> ExpiryGapAsync(IDatabase database, RedisKey key, RedisKey twin) =>
        (long)await database.ScriptEvaluateAsync("return redis.call('PTTL', KEYS[1]) - redis.call('PTTL', KEYS[2])", [key, twin]);

    // Records the capture time the unit reads on the publishing server, from the capture script or from the server clock of the watched capture.
    // A shift moves the capture time the unit reads, as a step of the publishing server's clock after the capture would. Only the first server
    // clock read is the watched capture's; later reads are the clock after the step.
    private static IDatabase ReadCapture(IDatabase database, Readings readings, TimeSpan shift = default)
    {
        var clockReads = 0;
        var mux = InterceptingProxy.Wrap(database.Multiplexer, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetServer) && args is [System.Net.EndPoint endpoint, ..] ? Server(database.Multiplexer.GetServer(endpoint)) : InterceptingProxy.Proceed);
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == "get_" + nameof(IDatabase.Multiplexer))
            {
                return mux;
            }

            return method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
                script.Contains(CaptureStep, StringComparison.Ordinal)
                ? CaptureAsync(script, keys, values, flags)
                : InterceptingProxy.Proceed;
        });

        async Task<RedisResult> CaptureAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            var reply = await database.ScriptEvaluateAsync(script, keys, values, flags);
            if ((RedisResult[]?)reply is not [var code, _, _] || (long)code != 0)
            {
                return reply;
            }

            var shifted = ShiftCapture(reply, shift);
            readings.CapturedAt = (long)((RedisResult[])shifted!)[2];
            return shifted;
        }

        IServer Server(IServer server) => InterceptingProxy.Wrap(server, (method, args) =>
            method.Name == nameof(IServer.TimeAsync) && args is [CommandFlags flags] && Interlocked.Increment(ref clockReads) == 1 ? TimeAsync(server, flags) : InterceptingProxy.Proceed);

        async Task<DateTime> TimeAsync(IServer server, CommandFlags flags)
        {
            var now = await server.TimeAsync(flags) + shift;
            readings.CapturedAt = new DateTimeOffset(now, TimeSpan.Zero).ToUnixTimeMilliseconds();
            return now;
        }
    }

    // Records the remaining life SNAP reads with the value, from the snapshot script or from the PTTL of the watched snapshot.
    private static IDatabase ReadLife(IDatabase database, Readings readings)
    {
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                return Transaction(database.CreateTransaction(args.Length > 0 ? args[0] : null));
            }

            return method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
                script.Contains(SnapshotStep, StringComparison.Ordinal)
                ? SnapshotAsync(script, keys, values, flags)
                : InterceptingProxy.Proceed;
        });

        async Task<RedisResult> SnapshotAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            var reply = await database.ScriptEvaluateAsync(script, keys, values, flags);
            if ((RedisResult[]?)reply is [_, _, var life, ..])
            {
                Record((long)life);
            }

            return reply;
        }

        ITransaction Transaction(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, args) =>
            method.Name == nameof(ITransaction.ExecuteAsync) && args is ["PTTL", ICollection<object> keys, CommandFlags flags] ? PttlAsync(transaction, keys, flags) : InterceptingProxy.Proceed);

        async Task<RedisResult> PttlAsync(ITransaction transaction, ICollection<object> keys, CommandFlags flags)
        {
            var life = await transaction.ExecuteAsync("PTTL", keys, flags);
            Record((long)life);
            return life;
        }

        void Record(long life)
        {
            if (life >= 0 && readings.Life == Readings.Unread)
            {
                readings.Life = life;
            }
        }
    }

    // The source's clock as it reads when it runs behind the target's: the absolute expiry SNAP reads moves back, from the script or from the
    // PEXPIRETIME or TIME replies of the watched snapshot. The source's own expiries do not move.
    private static IDatabase SourceClockBehind(IDatabase database, TimeSpan behind)
    {
        var by = (long)behind.TotalMilliseconds;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.CreateTransaction))
            {
                return Transaction(database.CreateTransaction(args.Length > 0 ? args[0] : null));
            }

            return method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags] &&
                script.Contains(SnapshotStep, StringComparison.Ordinal)
                ? SnapshotAsync(script, keys, values, flags)
                : InterceptingProxy.Proceed;
        });

        async Task<RedisResult> SnapshotAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            var reply = await database.ScriptEvaluateAsync(script, keys, values, flags);
            if ((RedisResult[]?)reply is not { Length: > 5 } parts || (long)parts[5] < 0)
            {
                return reply;
            }

            var shifted = (RedisResult[])parts.Clone();
            shifted[5] = RedisResult.Create((RedisValue)((long)parts[5] - by));
            return RedisResult.Create(shifted);
        }

        ITransaction Transaction(ITransaction transaction) => InterceptingProxy.Wrap(transaction, (method, args) =>
            method.Name == nameof(ITransaction.ExecuteAsync) && args is [string command and ("TIME" or "PEXPIRETIME"), ICollection<object> keys, CommandFlags flags]
                ? BehindAsync(transaction, command, keys, flags)
                : InterceptingProxy.Proceed);

        async Task<RedisResult> BehindAsync(ITransaction transaction, string command, ICollection<object> keys, CommandFlags flags)
        {
            var reply = await transaction.ExecuteAsync(command, keys, flags);
            if (command == "PEXPIRETIME")
            {
                return (long)reply < 0 ? reply : RedisResult.Create((RedisValue)((long)reply - by));
            }

            var clock = (RedisResult[])reply!;
            return RedisResult.Create([RedisResult.Create((RedisValue)((long)clock[0] - (by / 1000))), clock[1]]);
        }
    }

    // CAP replies {0, fence, capture time}; the test moves the capture time as a step of the publishing server's clock would.
    private static RedisResult ShiftCapture(RedisResult captured, TimeSpan by)
    {
        var parts = (RedisResult[])captured!;
        var at = (long)parts[2] + (long)by.TotalMilliseconds;
        return RedisResult.Create([parts[0], parts[1], RedisResult.Create((RedisValue)at)]);
    }

    private sealed class Readings
    {
        public const long Unread = long.MinValue;

        public long CapturedAt { get; set; }

        public long Life { get; set; } = Unread;
    }
}
