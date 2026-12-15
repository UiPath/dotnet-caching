using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The writer when the caller cancels after a step landed, when a lifetime cannot be written, and when a program has no steps.
public sealed partial class InstancePromotionTests
{
    private static readonly InstanceMoveCacheRequirements DurableOrigin = new("durable", Durable: true);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_caller_cancellation_in_the_replica_wait_after_the_first_step_landed_is_unknown(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "cancel-first";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        using var caller = new CancellationTokenSource();

        var result = await CancellingWriter(kit, caller).WriteAsync(kit.Group, logical, DurableOrigin, state, "v1", MoveScripts.NoExpiry, caller.Token);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_caller_cancellation_in_the_replica_wait_after_a_checked_source_write_is_unknown(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Preparing };
        var logical = kit.LibraryPrefix + "cancel-checked";
        using var caller = new CancellationTokenSource();

        var result = await CancellingWriter(kit, caller).WriteAsync(kit.Group, logical, DurableOrigin, state, "v1", MoveScripts.NoExpiry, caller.Token);

        using var scope = new AssertionScope();
        result.Outcome.Should().Be(InstanceWriteOutcome.Unknown);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-2L)]
    public async Task A_lifetime_that_is_neither_no_expiry_nor_positive_is_refused_before_the_first_step(long lifetime)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "bad-life";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");

        var write = () => Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v1", lifetime, Ct);

        await write.Should().ThrowAsync<ArgumentOutOfRangeException>();
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v0");
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().BeFalse();
    }

    [Theory]
    [InlineData((int)InstanceWriteProgram.Closed)]
    [InlineData(99)]
    public async Task A_program_with_no_steps_throws_before_any_command(int program)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "no-steps";
        await kit.RawDst.StringSetAsync(Records(kit, RecordSide.Dst, logical).Effect.Data, "n0");
        var call = new InstanceWriter.WriteCall(kit.Group, logical, state.Id, "v1", MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);

        var run = () => Writer(kit).RunAsync((InstanceWriteProgram)program, call, Ct);

        await run.Should().ThrowAsync<InvalidOperationException>();
        (await kit.RawDst.StringGetAsync(Records(kit, RecordSide.Dst, logical).Effect.Data)).Should().Be((RedisValue)"n0");
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().BeFalse();
    }

    // A writer whose replica wait is where the caller cancels: after the first effect landed.
    private static InstanceWriter CancellingWriter(TwoServerKit kit, CancellationTokenSource caller) =>
        new(Witness(kit), Breaker(kit), TimeSpan.FromHours(1), new ReplicaWaitHook((_, _, token) =>
        {
            caller.Cancel();
            token.ThrowIfCancellationRequested();
            return Task.FromResult(true);
        }));
}
