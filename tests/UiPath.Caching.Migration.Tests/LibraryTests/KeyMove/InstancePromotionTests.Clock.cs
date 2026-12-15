using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_moved_fence_or_identity_is_reported_before_a_stepped_back_clock(bool scripts, bool fenceReplaced)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "fence-and-clock";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var to = Records(kit, RecordSide.Dst, logical).Effect;

        // The capture reads a day ahead of the publisher's clock, and the fence or the control identity moves after it.
        var cut = AtCall(
            ReadCapture(kit.RawDst, new Readings(), TimeSpan.FromDays(1)),
            1,
            after: () => fenceReplaced ? kit.RawDst.StringSetAsync(to.Fence, "writer") : kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Id, "after-repair"));

        (await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct))
            .Should().Be(fenceReplaced ? InstancePromotionOutcome.FenceMoved : InstancePromotionOutcome.Refused);

        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_snapshot_that_could_not_measure_the_source_expiry_writes_no_copy_record(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "unmeasured";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // On the script path the snapshot reports -3, as three failed tries leave it. On the watched path the two clock reads of the snapshot differ by a millisecond.
        var witness = VersionedWitness(kit, BeforeExpiryTime, UnmeasuredExpiry(kit.RawSrc));

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, logical).Effect.Marker.Append(CopyRecordSuffix))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_copy_whose_source_expiry_was_not_measured_by_the_retry_keeps_the_source_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "unmeasured-retry";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        (await Witness(kit, dst: EndAfterPublish(kit)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        // The retry is a minute late, so only the copy record could let it go on, and a snapshot without a measured expiry cannot use it.
        var next = VersionedWitness(kit, BeforeExpiryTime, UnmeasuredExpiry(kit.RawSrc), ReadCapture(kit.RawDst, new Readings(), TimeSpan.FromMinutes(-1)));

        (await next.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.TargetDiffers);

        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Fact]
    public async Task A_copy_record_never_expires_before_its_copy_when_the_server_does_not_freeze_time()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "record-order";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        (await VersionedWitness(kit, BeforeAbsoluteExpiry).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        // The record is read first, so a copy that outlives it by a millisecond reads as the record having the less life left.
        var record = Records(kit, RecordSide.Dst, logical).Effect.Marker.Append(CopyRecordSuffix);
        var gap = (long)await kit.RawDst.ScriptEvaluateAsync("return redis.call('PTTL', KEYS[1]) - redis.call('PTTL', KEYS[2])", [record, N(kit, logical)]);
        gap.Should().BeGreaterThanOrEqualTo(0);
    }

    // The source's expiry as a snapshot that could not measure it reports it: -3 from the script, or a second clock read of the watched snapshot that differs.
    private static IDatabase UnmeasuredExpiry(IDatabase database)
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
            if ((RedisResult[]?)reply is not { Length: > 5 } parts || (long)parts[5] < 0)
            {
                return reply;
            }

            var unmeasured = (RedisResult[])parts.Clone();
            unmeasured[5] = RedisResult.Create((RedisValue)MoveScripts.UnmeasuredExpiry);
            return RedisResult.Create(unmeasured);
        }

        ITransaction Transaction(ITransaction transaction)
        {
            var reads = 0;
            return InterceptingProxy.Wrap(transaction, (method, args) =>
                method.Name == nameof(ITransaction.ExecuteAsync) && args is [TimeCommand, ICollection<object> keys, CommandFlags flags] && ++reads == 2
                    ? LaterAsync(transaction, keys, flags)
                    : InterceptingProxy.Proceed);
        }

        async Task<RedisResult> LaterAsync(ITransaction transaction, ICollection<object> keys, CommandFlags flags)
        {
            var clock = (RedisResult[])(await transaction.ExecuteAsync(TimeCommand, keys, flags))!;
            return RedisResult.Create([clock[0], RedisResult.Create((RedisValue)((long)clock[1] + 1000))]);
        }
    }
}
