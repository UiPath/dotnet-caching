using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

// The fills, SetIfChangedAsync and the repair of unreadable bytes meet frames through late reads; a fresh frame with a window is read again through the anchored read.
public sealed partial class EntryFrameReadIntegrationTests
{
    public enum Held
    {
        FreshWindowed,
        ExpiredByFrame,
        ExpiredByKey,
        ValidatorsOnly,
        Plain,
        PlainNull,
        FramedNull,
    }

    public enum Generated
    {
        Single,
        Batch,
    }

    public static TheoryData<Held, bool, Scripts> ChangeRows
    {
        get
        {
            var data = new TheoryData<Held, bool, Scripts>();
            foreach (var held in Enum.GetValues<Held>())
            {
                foreach (var equal in new[] { true, false })
                {
                    data.Add(held, equal, Scripts.Off);
                    data.Add(held, equal, Scripts.On);
                }
            }

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(ChangeRows))]
    public async Task SetIfChangedAsync_judges_a_stored_frame_and_answers_its_logical_expiration(Held held, bool equal, Scripts scripts)
    {
        var node = await NodeAsync(scripts, o => o.CacheNullValues = true);
        var (key, raw) = await KeyAsync(node);
        var storedValue = held is Held.PlainNull or Held.FramedNull ? null : "A";
        var inner = storedValue is null ? [] : node.Encode(storedValue, null);
        var keyTtl = TimeSpan.FromMinutes(10);
        var stored = held switch
        {
            Held.FreshWindowed => EntryFrame.Write(inner, _time.GetUtcNow().AddMinutes(1), Window, null),
            Held.ExpiredByFrame => EntryFrame.Write(inner, _time.GetUtcNow().AddMinutes(-1), Window, null),
            Held.ExpiredByKey => EntryFrame.Write(inner, _time.GetUtcNow().AddHours(1), Window, null),
            Held.ValidatorsOnly or Held.FramedNull => EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null)),
            _ => inner,
        };
        await StoreAsync(raw, stored, held == Held.ExpiredByKey ? Window - TimeSpan.FromSeconds(5) : keyTtl);
        var comparer = new CountingComparer();
        var value = equal ? storedValue : "new";

        var result = await node.Cache.SetIfChangedAsync(key, value, comparer, Long, null, Ct);
        var after = (byte[]?)await Db.StringGetAsync(raw);

        switch (held)
        {
            case Held.FreshWindowed when equal:
                result.Outcome.Should().Be(ChangeOutcome.Unchanged);
                result.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow().AddMinutes(1), Slack, "the logical expiration, never the key's deadline");
                after.Should().Equal(stored);
                break;
            case Held.ExpiredByFrame or Held.ExpiredByKey:
                comparer.Calls.Should().Be(0, "an expired frame counts as absent");
                result.Outcome.Should().Be(ChangeOutcome.Filled, "an expired frame counts as absent");
                after.Should().Equal(node.Encode(value!, null));
                break;
            case not Held.FreshWindowed when equal:
                result.Outcome.Should().Be(ChangeOutcome.Unchanged);
                result.Expiration!.Value.Should().BeCloseTo(_time.GetUtcNow() + keyTtl, Slack, "the key's deadline, as today");
                after.Should().Equal(stored);
                break;
            default:
                result.Outcome.Should().Be(ChangeOutcome.Replaced);
                after.Should().Equal(node.Encode("new", null));
                break;
        }
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task A_layered_SetIfChanged_over_an_unchanged_frame_keeps_the_local_copy_until_the_logical_expiration(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromSeconds(10));

        var result = await node.Layered.SetIfChangedAsync(key, "A", StringComparer.Ordinal, Long, null, Ct);
        _time.Advance(TimeSpan.FromSeconds(11));

        result.Outcome.Should().Be(ChangeOutcome.Unchanged);
        (await HoldsLocalCopyAsync(node, key, raw)).Should().BeFalse("the local copy ended at the logical expiration, ten seconds out");
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task SetIfChangedAsync_reads_a_fresh_windowed_frame_again_before_the_comparer_runs(Scripts scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            node.Redis.BeforeAnchoredRead = null;
            await StoreFrameAsync(node, raw, "B", TimeSpan.FromMinutes(1));
        };
        var comparer = new CountingComparer();
        node.ClearLog();

        var result = await node.Cache.SetIfChangedAsync(key, "C", comparer, Long, null, Ct);

        comparer.Seen.Should().Equal(["B"], "the comparer sees the second read alone, and the compare-and-set expects its bytes");
        result.Outcome.Should().Be(ChangeOutcome.Replaced);
        ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(node.Encode("C", null));
        node.Log().Count(c => scripts == Scripts.On ? IsScript(c) : c == "MULTI").Should().BeGreaterThanOrEqualTo(2, "the snapshot, then the anchored read");
    }

    [Fact]
    public async Task An_unchanged_answer_counts_from_before_the_send()
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(10));
        var sent = _time.GetUtcNow();
        node.AnswerTtlWith(static () => Window + TimeSpan.FromSeconds(10));
        OnceAfterReply(node, () => _time.Advance(Hold));
        var unchanged = await node.Cache.SetIfChangedAsync(key, "A", StringComparer.Ordinal, Long, null, Ct);
        node.AnswerTtlWith(null);

        await StoreFrameAsync(node, raw, "A", TimeSpan.FromHours(1), keyTtl: Window + TimeSpan.FromSeconds(1));
        OnceAfterReply(node, () => _time.Advance(Hold));
        var expired = await node.Cache.SetIfChangedAsync(key, "A", StringComparer.Ordinal, Long, null, Ct);

        unchanged.Outcome.Should().Be(ChangeOutcome.Unchanged);
        unchanged.Expiration!.Value.Should().BeCloseTo(sent + TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(1));
        expired.Outcome.Should().Be(ChangeOutcome.Filled, "the frame was expired at the judgment, so the new value is stored");
        ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(node.Encode("A", null));
    }

    [Fact]
    public async Task A_batch_fill_winner_reread_demands_the_primary_after_the_read_window()
    {
        var node = await NodeAsync(Scripts.On, o =>
        {
            o.ReadFrom = RedisReadFrom.Replica;
            o.MasterReadWindow = TimeSpan.FromSeconds(1);
        });
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "winner", TimeSpan.FromMinutes(1));
        node.Redis.BeforeAnchoredRead = () =>
        {
            _time.Advance(Hold);
            node.ClearLog();
            return Task.CompletedTask;
        };

        var result = await node.Redis.TryFillManyAsync<string>([new(key, "loser")], _time.GetUtcNow() + Long, null, Ct);
        var log = node.RawLog();

        result.Single().Existing.Should().Be("winner");
        log.Select(c => c.Command).Should().Equal("MULTI", "MGET", "PTTL", "EXEC");
        log.Skip(1).Should().OnlyContain(c => (c.Flags & CommandFlags.DemandMaster) == CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(Scripts.Off, false)]
    [InlineData(Scripts.Off, true)]
    [InlineData(Scripts.On, false)]
    [InlineData(Scripts.On, true)]
    public async Task A_batch_fill_retries_a_gone_winner_and_reports_live_unreadable_bytes(Scripts scripts, bool unreadable)
    {
        var node = await NodeAsync(scripts);
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "winner", TimeSpan.FromMinutes(1));
        node.Redis.BeforeAnchoredRead = async () =>
        {
            if (unreadable)
            {
                await Db.StringSetAsync(raw, "not json{", Long);
            }
            else
            {
                await Db.KeyDeleteAsync(raw);
            }
        };

        var result = await node.Redis.TryFillManyAsync<string>([new(key, "retry")], _time.GetUtcNow() + Long, null, Ct);

        result.Single().Outcome.Should().Be(unreadable ? FillOutcome.Unreadable : FillOutcome.Added);
        if (!unreadable)
        {
            ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(node.Encode("retry", null));
        }
    }

    [Fact]
    public async Task A_comparer_that_throws_on_a_framed_value_reaches_the_caller()
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        await StoreFrameAsync(node, raw, "A", TimeSpan.FromMinutes(1));

        var act = async () => await node.Cache.SetIfChangedAsync(key, "B", new ThrowingComparer(), Long, null, Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("comparer");
    }

    [Fact]
    public async Task A_failed_second_read_of_SetIfChangedAsync_is_a_Redis_failure()
    {
        var node = await NodeAsync();
        var (key, raw) = await KeyAsync(node);
        var stored = EntryFrame.Write(node.Encode("A", null), _time.GetUtcNow().AddMinutes(1), Window, null);
        await StoreAsync(raw, stored, Window * 2);
        node.Redis.AfterAnchoredRead = () => throw new TimeoutException("injected");

        var result = await node.Cache.SetIfChangedAsync(key, "B", StringComparer.Ordinal, Long, null, Ct);

        result.Outcome.Should().Be(ChangeOutcome.Failed);
        ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(stored);
    }

    [Theory]
    [InlineData(Generated.Single)]
    [InlineData(Generated.Batch)]
    public async Task An_unreadable_fill_loser_that_became_a_fresh_frame_before_the_repair_is_left_alone(Generated shape)
    {
        var (node, key, raw) = await UnreadableLoserAsync();
        node.Redis.BeforeUnreadableReread = async () =>
        {
            node.Redis.BeforeUnreadableReread = null;
            await StoreFrameAsync(node, raw, "F", TimeSpan.FromMinutes(1), keyTtl: TimeSpan.FromHours(1));
        };

        var answer = await GenerateOverUnreadableAsync(node, key, raw, shape);

        node.Redis.BeforeUnreadableReread.Should().BeNull("the fill read the unreadable bytes and went to repair them");
        TryReadFrame(await Db.StringGetAsync(raw), out var frame).Should().BeTrue("the frame is still there");
        ((IByteCodecCache)node.Redis).Decode<string>(frame.Inner.ToArray(), null).Value.Should().Be("F");
        if (shape == Generated.Single)
        {
            answer.Should().Be("F");
        }
    }

    [Theory]
    [InlineData(Generated.Single)]
    [InlineData(Generated.Batch)]
    public async Task An_unreadable_fill_loser_that_became_an_expired_frame_is_replaced_as_an_expired_frame(Generated shape)
    {
        var (node, key, raw) = await UnreadableLoserAsync();
        byte[]? expired = null;
        node.Redis.BeforeUnreadableReread = async () =>
        {
            node.Redis.BeforeUnreadableReread = null;
            expired = EntryFrame.Write(node.Encode("F", null), _time.GetUtcNow().AddMinutes(-1), Window, null);
            await StoreAsync(raw, expired, TimeSpan.FromHours(1));
        };

        await GenerateOverUnreadableAsync(node, key, raw, shape);

        expired.Should().NotBeNull("the fill read the unreadable bytes and went to repair them");
        ((byte[]?)await Db.StringGetAsync(raw)).Should().Equal(node.Encode("generated", null), "an expired frame is absent, so the fill replaced exactly the frame it read");
    }

    private static bool TryReadFrame(RedisValue value, out EntryFrame frame) => EntryFrame.TryRead((byte[]?)value ?? [], out frame);

    private async Task<(Node Node, CacheKey Key, RedisKey Raw)> UnreadableLoserAsync()
    {
        var node = await NodeAsync(configure: o =>
        {
            o.RemoveTombstone = TimeSpan.FromSeconds(30);
            o.RemoveUnreadable = false;
        });
        var (key, raw) = await KeyAsync(node);
        await Db.KeyDeleteAsync(raw);
        return (node, key, raw);
    }

    /// <summary>A GetOrAdd whose probe misses; its generator stores bytes nothing reads, so its fill loses to them.</summary>
    private async Task<string?> GenerateOverUnreadableAsync(Node node, CacheKey key, RedisKey raw, Generated shape)
    {
        if (shape == Generated.Single)
        {
            return await node.Cache.GetOrAddAsync<string>(
                key,
                async _ =>
                {
                    await Db.StringSetAsync(raw, "not json{", TimeSpan.FromHours(1));
                    return "generated";
                },
                Long,
                Ct);
        }

        var result = await node.Cache.GetOrAddAsync<string, int>(
            [new(key, 1)],
            async (states, _) =>
            {
                await Db.StringSetAsync(raw, "not json{", TimeSpan.FromHours(1));
                return [.. states.Select(s => new KeyValuePair<int, string?>(s, "generated"))];
            },
            Long,
            null,
            Ct);
        return result.Single().Value;
    }

    private sealed class CountingComparer : IEqualityComparer<string>
    {
        public int Calls => Seen.Count;

        public List<string?> Seen { get; } = [];

        public bool Equals(string? x, string? y)
        {
            Seen.Add(x);
            return string.Equals(x, y, StringComparison.Ordinal);
        }

        public int GetHashCode(string obj) => obj.GetHashCode(StringComparison.Ordinal);
    }

    private sealed class ThrowingComparer : IEqualityComparer<string>
    {
        public bool Equals(string? x, string? y) => throw new InvalidOperationException("comparer");

        public int GetHashCode(string obj) => 0;
    }
}
