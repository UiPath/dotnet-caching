using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    private const string CopyRecordSuffix = ":promotion-copy";
    private const string ExpiryTimeCommand = "PEXPIRETIME";
    private const string TimeCommand = "TIME";

    private static readonly Version BeforeAbsoluteExpiry = new(6, 0, 9);
    private static readonly Version BeforeExpiryTime = new(6, 2, 0);
    private static readonly Version ExpiryTimeVersion = new(7, 0, 0);

    [Theory]
    [InlineData("absent", nameof(InstancePromotionOutcome.ExpiryUnsupported))]
    [InlineData("equal", nameof(InstancePromotionOutcome.Moved))]
    [InlineData("deleted", nameof(InstancePromotionOutcome.SourceRetired))]
    [InlineData("other", nameof(InstancePromotionOutcome.TargetDiffers))]
    public async Task Before_6_2_without_scripts_a_unit_that_publishes_nothing_reports_its_own_outcome(string target, string expected)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "before-6.2-" + target;
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        switch (target)
        {
            case "equal":
                await kit.RawDst.StringSetAsync(N(kit, logical), "v1", TimeSpan.FromMinutes(30));
                break;
            case "deleted":
                await kit.RawDst.SetAddAsync(dst.Effect.Tokens, state.Id + "/delete");
                break;
            case "other":
                await kit.RawDst.StringSetAsync(N(kit, logical), "v2", TimeSpan.FromMinutes(30));
                break;
        }

        // Only a publish needs PXAT. The target checks run first, so a target that needs no publish ends as it would from 6.2.
        var outcome = await VersionedWitness(kit, BeforeAbsoluteExpiry).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(Enum.Parse<InstancePromotionOutcome>(expected));
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().Be(target is "absent" or "other");
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be(target switch
        {
            "equal" => (RedisValue)"v1",
            "other" => (RedisValue)"v2",
            _ => RedisValue.Null,
        });
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task The_copy_record_holds_the_source_expiry_to_the_millisecond_on_either_read(bool scripts, bool expiryTime)
    {
        await using var kit = await OpenAsync(scripts);
        Assert.SkipWhen(expiryTime && kit.SrcCapabilities.Version < ExpiryTimeVersion, "PEXPIRETIME needs Redis 7.0; this source runs an older server.");
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "record-" + (expiryTime ? "pexpiretime" : "time");
        var expiry = await AbsoluteExpiryAsync(kit.RawSrc, L(kit, logical), "v1", TimeSpan.FromHours(1));

        // From 7.0 SNAP reads PEXPIRETIME. Before it, TIME plus PTTL between two clock reads of one millisecond, which 7.4 runs too when told it is older.
        var witness = VersionedWitness(kit, expiryTime ? kit.SrcCapabilities.Version : BeforeExpiryTime);

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        var record = Records(kit, RecordSide.Dst, logical).Effect.Marker.Append(CopyRecordSuffix);
        (await kit.RawDst.StringGetAsync(record)).Should().Be((RedisValue)expiry);
        (await ExpiryGapAsync(kit.RawDst, N(kit, logical), record)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
    }

    [Theory]
    [InlineData(true, "6.2.14", false)]
    [InlineData(false, "6.2.14", false)]
    [InlineData(true, "7.0.0", true)]
    [InlineData(false, "7.0.0", true)]
    public async Task The_7_0_threshold_picks_the_expiry_read(bool scripts, string version, bool expiryTime)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "threshold";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var asked = new List<string>();
        var supported = kit.SrcCapabilities.Version >= ExpiryTimeVersion;

        // The test records which read the version picks, and runs it only where the server has it.
        var src = ExpiryReads(kit.RawSrc, asked, supported);
        await VersionedWitness(kit, Version.Parse(version), src).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        asked.Should().NotBeEmpty();
        asked.Should().AllBe(expiryTime ? ExpiryTimeCommand : TimeCommand);
    }

    // A witness whose two sides take the given server version, as a probe of an older or newer server would report it.
    private static InstanceWitness VersionedWitness(TwoServerKit kit, Version version, IDatabase? src = null, IDatabase? dst = null)
    {
        var srcSide = Versioned(kit.SrcCapabilities);
        var dstSide = Versioned(kit.DstCapabilities);
        return new InstanceWitness(kit.Placement, Scripts, kit.Generations, kit.Time);

        MoveScripts Scripts(RecordSide side) => side == RecordSide.Src ? srcSide.MoveScriptsOn(src ?? kit.RawSrc, "src") : dstSide.MoveScriptsOn(dst ?? kit.RawDst, "dst");

        SideCapabilities Versioned(SideCapabilities side) => side with { Masters = [.. side.Masters.Select(master => master with { Version = version })] };
    }

    // Sets a value that expires at an absolute time on its server's clock, and returns that time. The test asserts no elapsed time.
    private static async Task<long> AbsoluteExpiryAsync(IDatabase database, RedisKey key, RedisValue value, TimeSpan life) =>
        (long)await database.ScriptEvaluateAsync(
            "local t = redis.call('TIME') local at = t[1] * 1000 + math.floor(t[2] / 1000) + tonumber(ARGV[2]) " +
            "redis.call('SET', KEYS[1], ARGV[1], 'PXAT', string.format('%.0f', at)) return string.format('%.0f', at)",
            [key],
            [value, (long)life.TotalMilliseconds]);

    // Records the expiry read of each snapshot: PEXPIRETIME, or TIME around the PTTL. A read the server lacks is not sent.
    private static IDatabase ExpiryReads(IDatabase database, List<string> asked, bool supported)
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

        Task<RedisResult> SnapshotAsync(string script, RedisKey[] keys, RedisValue[] values, CommandFlags flags)
        {
            var wants = values[1].ToString().Contains('l', StringComparison.Ordinal);
            if (wants)
            {
                asked.Add(values[2] == "1" ? ExpiryTimeCommand : TimeCommand);
            }

            var sent = (RedisValue[])values.Clone();
            sent[2] = values[2] == "1" && !supported ? "0" : values[2];
            return database.ScriptEvaluateAsync(script, keys, sent, flags);
        }

        ITransaction Transaction(ITransaction transaction)
        {
            var timed = false;
            return InterceptingProxy.Wrap(transaction, (method, args) =>
            {
                if (method.Name != nameof(ITransaction.ExecuteAsync) || args is not [string command, ICollection<object>, CommandFlags])
                {
                    return InterceptingProxy.Proceed;
                }

                if (command == ExpiryTimeCommand)
                {
                    asked.Add(ExpiryTimeCommand);
                    return supported ? InterceptingProxy.Proceed : Task.FromResult(RedisResult.Create((RedisValue)MoveScripts.UnmeasuredExpiry));
                }

                if (command == TimeCommand && !timed)
                {
                    timed = true;
                    asked.Add(TimeCommand);
                }

                return InterceptingProxy.Proceed;
            });
        }
    }
}
