using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The source steps and the room take of a server that refuses scripts: a transaction the server discards reaches the breaker when the source cannot serve, and the room script is judged like the others.
public sealed partial class InstancePromotionTests
{
    private const int SeededProven = MoveScripts.CompactAt;

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OutOfMemoryReply, null)]
    [InlineData(OtherReply, false)]
    public async Task A_source_delete_the_server_discards_blames_the_source_only_when_it_cannot_serve(string reply, bool? blamesSource)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "src-delete-discarded";
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: DiscardAtCall(kit.RawSrc, 1, Refusal(reply)), breaker: breaker);

        var result = await writer.ClearSourceAsync(kit.Group, logical, state, Ct);

        using var scope = new AssertionScope();
        result.Should().NotBeNull();
        result!.Value.Reason.Should().Be(ExecAbortReply);
        breaker.State.Should().Be((blamesSource ?? BelowQueuedDelete(kit.RawSrc, kit.SrcCapabilities.Version)) ? SourceBreakerState.Open : SourceBreakerState.Closed);
        (await kit.RawSrc.KeyExistsAsync(Records(kit, RecordSide.Src, logical).Effect.Data)).Should().BeFalse("the probe writes nothing");
    }

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OutOfMemoryReply, true)]
    [InlineData(OtherReply, false)]
    public async Task A_source_set_the_server_discards_blames_the_source_only_when_it_cannot_serve(string reply, bool blamesSource)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "src-set-discarded";
        var data = Records(kit, RecordSide.Src, logical).Effect.Data;
        await kit.RawSrc.StringSetAsync(data, "v0", TimeSpan.FromHours(1));
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: DiscardAtCall(kit.RawSrc, 1, Refusal(reply)), breaker: breaker);
        var call = new InstanceWriter.WriteCall(kit.Group, logical, state.Id, "v1", MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);

        var result = await writer.RunAsync(InstanceWriteProgram.CheckedSource, call, Ct);

        using var scope = new AssertionScope();
        result.Reason.Should().Be(ExecAbortReply);
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
        (await kit.RawSrc.StringGetAsync(data)).Should().Be((RedisValue)"v0", "the probe leaves the value as it is");
        (await kit.RawSrc.KeyTimeToLiveAsync(data)).Should().BeGreaterThan(TimeSpan.Zero, "and its life");
    }

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OutOfMemoryReply, null)]
    [InlineData(OtherReply, false)]
    public async Task A_take_of_proven_tokens_the_server_discards_blames_the_source_only_when_it_cannot_serve(string reply, bool? blamesSource)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "take-discarded";
        await kit.RawSrc.SetAddAsync(Records(kit, RecordSide.Src, logical).Proven, [.. Enumerable.Range(0, SeededProven).Select(i => (RedisValue)(state.Id + "/proven" + i))]);
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: DiscardAtCall(kit.RawSrc, 1, Refusal(reply)), breaker: breaker);
        var call = new InstanceWriter.WriteCall(kit.Group, logical, state.Id, "v1", MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);

        var result = await writer.RunAsync(InstanceWriteProgram.SourceThenTarget, call, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, ExecAbortReply));
        breaker.State.Should().Be((blamesSource ?? BelowQueuedDelete(kit.RawSrc, kit.SrcCapabilities.Version)) ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OtherReply, false)]
    public async Task A_room_script_that_fails_blames_the_source_only_when_it_cannot_serve(string reply, bool blamesSource)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "room-fails";
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: FailRoomScript(kit.RawSrc, new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply)), breaker: breaker);
        var call = new InstanceWriter.WriteCall(kit.Group, logical, state.Id, "v1", MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);

        var result = await writer.RunAsync(InstanceWriteProgram.SourceThenTarget, call, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, reply));
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_probe_that_times_out_counts_the_source_once()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "probe-times-out";
        var breaker = Breaker(kit, failures: 2);
        var writer = Writer(kit, src: DiscardAtCall(DiscardAtCall(kit.RawSrc, 1, Sent(NoReply)), 2, Sent(NoReply)), breaker: breaker);

        var first = await writer.ClearSourceAsync(kit.Group, logical, state, Ct);
        var afterFirst = breaker.State;
        var second = await writer.ClearSourceAsync(kit.Group, logical, state, Ct);

        using var scope = new AssertionScope();
        first!.Value.Reason.Should().Be(ExecAbortReply);
        second!.Value.Reason.Should().Be(ExecAbortReply);
        afterFirst.Should().Be(SourceBreakerState.Closed, "one failure of two: the discard and its probe count once");
        breaker.State.Should().Be(SourceBreakerState.Open, "the second discarded write is the second count");
    }

    [Theory]
    [InlineData(ProductVariant.Redis, "7.2.4", "7.2.4", false)]
    [InlineData(ProductVariant.Redis, "7.4.0", "7.4.0", true)]
    [InlineData(ProductVariant.Redis, "8.0.0", "6.2.0", false)]
    [InlineData(ProductVariant.Redis, "8.0.0", null, false)]
    [InlineData(ProductVariant.Valkey, "7.2.4", "7.2.4", false)]
    [InlineData(ProductVariant.Valkey, "8.0.3", "7.2.4", false)]
    [InlineData(ProductVariant.Valkey, "8.1.12", "7.2.4", true)]
    [InlineData(ProductVariant.Valkey, "9.2.0", "7.2.4", true)]
    [InlineData(ProductVariant.Valkey, "8.1.0-rc1", "7.2.4", false)]
    [InlineData(ProductVariant.Valkey, null, "7.2.4", false)]
    [InlineData(ProductVariant.Garnet, "1.0.0", "8.0.0", false)]
    [InlineData(ProductVariant.Dragonfly, "1.0.0", "8.0.0", false)]
    public void A_delete_only_transaction_is_queued_under_a_full_memory_by_the_product_and_its_own_version(ProductVariant product, string? productVersion, string? reportedVersion, bool queued)
    {
        var reported = reportedVersion is null ? null : Version.Parse(reportedVersion);

        MoveScripts.QueuesDeletes(product, productVersion, reported).Should().Be(queued);
    }

    [Fact]
    public async Task The_probe_of_a_discarded_source_step_is_sent_to_the_control_key_and_never_to_the_data_key()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "probe-key";
        var effect = Records(kit, RecordSide.Src, logical).Effect;
        var probed = new List<RedisKey>();
        var src = InterceptingProxy.Wrap(DiscardAtCall(kit.RawSrc, 1, null), (method, args) =>
        {
            if (method.Name is nameof(IDatabase.StringSetRangeAsync) or nameof(IDatabase.HashDeleteAsync) && args is [RedisKey key, ..])
            {
                probed.Add(key);
            }

            return InterceptingProxy.Proceed;
        });
        var writer = Writer(kit, src: src, breaker: Breaker(kit, failures: 1));

        _ = await writer.ClearSourceAsync(kit.Group, logical, state, Ct);

        probed.Should().ContainSingle().Which.Should().Be(effect.Control).And.NotBe(effect.Data);
    }

    [Fact]
    public async Task A_probe_that_is_cancelled_leaves_the_result_of_the_write()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "probe-cancelled";
        var breaker = Breaker(kit, failures: 1);
        var probing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writer = Writer(kit, src: HangProbe(DiscardAtCall(kit.RawSrc, 1, null), probing), breaker: breaker);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var write = writer.ClearSourceAsync(kit.Group, logical, state, cancel.Token);
        await probing.Task.WaitAsync(Ct);
        await cancel.CancelAsync();
        var result = await write;

        using var scope = new AssertionScope();
        result!.Value.Reason.Should().Be(ExecAbortReply);
        breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_take_of_proven_tokens_the_destination_discards_blames_no_source()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "dst-take-discarded";
        await kit.RawDst.SetAddAsync(Records(kit, RecordSide.Dst, logical).Proven, [.. Enumerable.Range(0, SeededProven).Select(i => (RedisValue)(state.Id + "/proven" + i))]);
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, dst: DiscardAtCall(kit.RawDst, 1, Refusal(ReadOnlyReply)), breaker: breaker);
        var call = new InstanceWriter.WriteCall(kit.Group, logical, state.Id, "v1", MoveScripts.NoExpiry, MoveScripts.NewNonce(), null);

        var result = await writer.RunAsync(InstanceWriteProgram.SourceThenTarget, call, Ct);

        using var scope = new AssertionScope();
        result.Should().Be(new InstanceWriteResult(InstanceWriteOutcome.NotSent, ExecAbortReply));
        breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData("WRONGTYPE Operation against a key holding the wrong kind of value")]
    [InlineData("NOPERM this user has no permissions to run the 'hdel' command")]
    [InlineData("ERR unknown error")]
    public async Task A_probe_that_gets_an_error_reply_which_is_no_refusal_to_serve_blames_no_source(string reply)
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "probe-error-reply";
        var breaker = Breaker(kit, failures: 1);
        var writer = Writer(kit, src: DiscardAtCall(kit.RawSrc, 1, Refusal(reply)), breaker: breaker);

        var result = await writer.ClearSourceAsync(kit.Group, logical, state, Ct);

        using var scope = new AssertionScope();
        result!.Value.Reason.Should().Be(ExecAbortReply);
        breaker.State.Should().Be(SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(ReadOnlyReply, true)]
    [InlineData(OtherReply, false)]
    public async Task A_reverse_unmark_the_server_discards_is_probed_once_and_blames_the_source_only_when_it_cannot_serve(string reply, bool blamesSource)
    {
        await using var kit = await OpenAsync(scripts: false, reverse: true);
        var state = (await kit.ReadStateAsync())! with { State = KeyMoveStates.Copying };
        var logical = kit.LibraryPrefix + "unmark-discarded";
        var marker = Records(kit, RecordSide.Src, logical).Effect.Marker;
        var probes = 0;
        var breaker = Breaker(kit, failures: 1);
        var src = CountProbes(DiscardTransactionOf(kit.RawSrc, marker, Refusal(reply)), () => Interlocked.Increment(ref probes));
        var writer = Writer(kit, src: src, breaker: breaker);

        var result = await writer.WriteAsync(kit.Group, logical, NoOriginCache, state, NewValue, MoveScripts.NoExpiry, Ct);

        using var scope = new AssertionScope();
        result.Reason.Should().Be(blamesSource ? ReadOnlyReply : ExecAbortReply);
        probes.Should().Be(1, "the unmark probes the primary itself, and the writer does not probe again");
        breaker.State.Should().Be(blamesSource ? SourceBreakerState.Open : SourceBreakerState.Closed);
    }

    [Fact]
    public async Task An_applied_write_sends_no_probe()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "no-probe";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v0");
        var probes = 0;
        var counted = InterceptingProxy.Wrap(kit.RawSrc, (method, _) =>
        {
            if (method.Name is nameof(IDatabase.StringSetRangeAsync) or nameof(IDatabase.HashDeleteAsync))
            {
                Interlocked.Increment(ref probes);
            }

            return InterceptingProxy.Proceed;
        });
        var writer = Writer(kit, src: counted);

        var result = await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "v1", MoveScripts.NoExpiry, Ct);

        result.Outcome.Should().Be(InstanceWriteOutcome.Applied);
        probes.Should().Be(0);
    }

    // The probe write of nothing is taken and never answered: a lone HDEL from Redis 7.4, a SETRANGE below it.
    private static IDatabase HangProbe(IDatabase database, TaskCompletionSource probing) =>
        InterceptingProxy.Wrap(database, (method, _) =>
        {
            if (method.Name is not (nameof(IDatabase.HashDeleteAsync) or nameof(IDatabase.StringSetRangeAsync)))
            {
                return InterceptingProxy.Proceed;
            }

            probing.TrySetResult();
            return method.Name == nameof(IDatabase.HashDeleteAsync) ? new TaskCompletionSource<bool>().Task : new TaskCompletionSource<RedisValue>().Task;
        });

    // The script that checks room for a token fails with the exception.
    private static IDatabase FailRoomScript(IDatabase database, Exception failure) =>
        InterceptingProxy.Wrap(database, (method, args) =>
            method.Name == nameof(IDatabase.ScriptEvaluateAsync) && args is [string text, RedisKey[], RedisValue[], CommandFlags] && text.Contains(RoomStep, StringComparison.Ordinal)
                ? Task.FromException<RedisResult>(failure)
                : InterceptingProxy.Proceed);

    // The transaction that deletes this key fails its EXEC as a discarded one does; the write of nothing sent alone afterwards (HDEL from Redis 7.4, SETRANGE below) gets the refusal.
    private static IDatabase DiscardTransactionOf(IDatabase database, RedisKey key, Exception? refusal)
    {
        var discarded = false;
        return InterceptingProxy.Wrap(database, (method, args) =>
        {
            if (discarded && refusal is not null && method.Name == nameof(IDatabase.HashDeleteAsync))
            {
                return Task.FromException<bool>(refusal);
            }

            if (discarded && refusal is not null && method.Name == nameof(IDatabase.StringSetRangeAsync))
            {
                return Task.FromException<RedisValue>(refusal);
            }

            if (method.Name != nameof(IDatabase.CreateTransaction))
            {
                return InterceptingProxy.Proceed;
            }

            var deletesKey = false;
            return InterceptingProxy.Wrap(database.CreateTransaction(args.Length > 0 ? args[0] : null), (inner, queued) =>
            {
                if (inner.Name == nameof(ITransaction.KeyDeleteAsync) && queued is [RedisKey deleted, ..] && deleted == key)
                {
                    deletesKey = true;
                }

                if (inner.Name != nameof(ITransaction.ExecuteAsync) || !deletesKey)
                {
                    return InterceptingProxy.Proceed;
                }

                discarded = true;
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.ExecAbort, CommandFlags.None, ExecAbortReply));
            });
        });
    }

    private static IDatabase CountProbes(IDatabase database, Action probed) =>
        InterceptingProxy.Wrap(database, (method, _) =>
        {
            if (method.Name is nameof(IDatabase.StringSetRangeAsync) or nameof(IDatabase.HashDeleteAsync))
            {
                probed();
            }

            return InterceptingProxy.Proceed;
        });

    // On a server that refuses every queued command under a full memory, a transaction of deletes is discarded too, so the probe is the one a store gets.
    private static bool BelowQueuedDelete(IDatabase database, Version version)
    {
        var product = database.Multiplexer.GetServers()[0].GetProductVariant(out var productVersion);
        return !MoveScripts.QueuesDeletes(product, productVersion, version);
    }

    // The error a write of nothing gets when the primary refuses it; null for a discard whose cause is no refusal.
    private static RedisServerException? Refusal(string reply) => reply == OtherReply ? null : new RedisServerException(RedisErrorKind.None, CommandFlags.None, reply);
}
