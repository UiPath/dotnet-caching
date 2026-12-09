using System.Reflection;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Writes made while the shared tier is down are noted with their stamp and sent again once a view, a clock sample and an open verdict allow it.</summary>
public class WriteReplayTests
{
    private const string Key = "k";
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 8, 0, 0, TimeSpan.Zero);
    private static readonly CachePolicy? NoPolicy = null;
    private static readonly CachePolicy BackgroundPolicy = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30), BackgroundDistributedWrite = true };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Whether the answer completes the note, announces it, and drops the local copy.
    public static TheoryData<string, bool, bool, bool> Answers() => new()
    {
        { nameof(ReplayAnswer.Written), true, true, false },
        { nameof(ReplayAnswer.Same), true, true, false },
        { nameof(ReplayAnswer.Lost), true, false, true },
        { nameof(ReplayAnswer.Skipped), true, false, false },
        { nameof(ReplayAnswer.Failed), false, false, false },
        { nameof(ReplayAnswer.Held), false, false, false },
    };

    [Fact]
    public async Task A_set_made_while_the_tier_is_down_is_sent_again_once_with_its_own_stamp_and_announced()
    {
        using var rig = new Rig();
        rig.Down();
        var stamp = rig.Ms;
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Clock.Advance(TimeSpan.FromSeconds(3));

        rig.Cache.ReplayQueued.Should().Be(1);
        await rig.Up();

        var call = rig.Inner.Replayed.Should().ContainSingle().Subject;
        call.Should().Match<CachePeers.ReplayCall>(c => c.Key == Key && !c.Removal && (string?)c.Value == "v" && c.Stamp == stamp, "the stamp is the one of the set, not of the drain");
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Sets.Should().Be(1);
    }

    [Fact]
    public async Task A_removal_that_did_not_reach_the_tier_is_sent_again_with_the_same_random_bits_on_every_try()
    {
        using var rig = new Rig();
        var answers = new Queue<ReplayAnswer>([ReplayAnswer.Failed, ReplayAnswer.Written]);
        rig.Inner.Answer = _ => answers.Dequeue();
        rig.Inner.RemovesFail = true;
        await rig.Cache.RemoveAsync<string>(Key, Ct);
        rig.Inner.RemovesFail = false;
        await rig.Settled();

        rig.Cache.ReplayQueued.Should().Be(1, "the first try failed");
        var announced = rig.Removals;
        await rig.Retry();
        await rig.Retry();

        rig.Inner.Replayed.Should().HaveCount(2).And.OnlyContain(c => c.Removal && c.Key == Key);
        rig.Inner.Replayed.Select(c => c.Random).Distinct().Should().HaveCount(1);
        rig.Inner.Replayed.Select(c => c.Stamp).Distinct().Should().HaveCount(1);
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Removals.Should().Be(announced + 1, "only the try that landed announces");
    }

    [Fact]
    public async Task A_later_write_or_removal_of_the_key_replaces_its_note()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "one", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>(Key, "two", NoPolicy, Ct);
        rig.Cache.ReplayQueued.Should().Be(1, "one key, one note");
        rig.Inner.RemovesFail = true;
        await rig.Cache.RemoveAsync<string>(Key, Ct);
        await rig.Cache.SetAsync<string>("other", "x", NoPolicy, Ct);
        await rig.Cache.RemoveAsync<string>("other", Ct);
        await rig.Cache.SetAsync<string>("other", "y", NoPolicy, Ct);
        rig.Inner.RemovesFail = false;

        await rig.Up();

        rig.Inner.Replayed.Should().HaveCount(2);
        rig.Inner.Replayed.Single(c => c.Key == Key).Removal.Should().BeTrue("the removal is the latest write of the key");
        rig.Inner.Replayed.Single(c => c.Key == "other").Should().Match<CachePeers.ReplayCall>(c => !c.Removal && (string?)c.Value == "y");
    }

    [Fact]
    public async Task A_write_that_reached_the_tier_leaves_no_note_and_a_write_it_refused_leaves_one()
    {
        using var rig = new Rig();
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Inner.ReplayGate = open.Task;

        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Inner.WritesFail = true;
        await rig.Cache.SetAsync<string>("other", "v", NoPolicy, Ct);

        rig.Inner.Replayed.Should().BeEmpty("the drain is held at the tier, so nothing was sent");
        rig.Cache.ReplayQueued.Should().Be(1, "the refused write left a note, and the held drain has not ended it");
        open.SetResult();
        await rig.Settled();
        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == "other", "a tier that is up and open takes the write again at once");
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_or_removal_that_reaches_the_tier_ends_the_note_of_its_key(bool removal)
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "old", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Hold;
        await rig.Up();
        rig.Cache.ReplayQueued.Should().Be(1, "the verdict holds the note");

        if (removal)
        {
            await rig.Cache.RemoveAsync<string>(Key, Ct);
        }
        else
        {
            await rig.Cache.SetAsync<string>(Key, "new", NoPolicy, Ct);
        }

        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Verdict = ReplayVerdict.Open;
        await rig.Retry();
        rig.Inner.Replayed.Should().BeEmpty("the older write must not land over the newer one");
    }

    [Fact]
    public async Task A_batch_set_and_a_batch_removal_note_each_key()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetManyAsync<string>([new KeyValuePair<CacheKey, string?>("a", "1"), new KeyValuePair<CacheKey, string?>("b", "2")], NoPolicy, Ct);
        rig.Inner.RemovesFail = true;
        await rig.Cache.RemoveManyAsync<string>([new CacheKey("c"), new CacheKey("d")], Ct);
        rig.Inner.RemovesFail = false;

        rig.Cache.ReplayQueued.Should().Be(4);
        await rig.Up();

        rig.Inner.Replayed.Where(c => !c.Removal).Select(c => c.Key).Should().BeEquivalentTo("a", "b");
        rig.Inner.Replayed.Where(c => c.Removal).Select(c => c.Key).Should().BeEquivalentTo("c", "d");
    }

    [Fact]
    public async Task A_fill_makes_no_note()
    {
        using var rig = new Rig();
        rig.Down();

        (await rig.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("v"), NoPolicy, Ct)).Should().Be("v");

        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Theory]
    [InlineData("no stamp")]
    [InlineData("hold")]
    [InlineData("drop")]
    public async Task A_write_makes_no_note_without_a_stamp_or_an_open_verdict(string reason)
    {
        using var rig = new Rig();
        switch (reason)
        {
            case "no stamp":
                rig.Inner.StampNow = static () => 0;
                break;
            case "hold":
                rig.Verdict = ReplayVerdict.Hold;
                rig.Publish();
                break;
            default:
                rig.Verdict = ReplayVerdict.Drop;
                rig.Publish();
                break;
        }

        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Inner.RemovesFail = true;
        await rig.Cache.RemoveAsync<string>("other", Ct);

        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_key_beyond_the_limit_is_refused_and_a_key_that_has_a_note_still_replaces_it()
    {
        using var rig = new Rig(limit: 2);
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);

        await rig.Cache.SetAsync<string>("c", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("a", "2", NoPolicy, Ct);

        rig.Cache.ReplayQueued.Should().Be(2);
        rig.Cache.ReplayRefused.Should().Be(1);
        await rig.Up();
        rig.Inner.Replayed.Select(c => c.Key).Should().BeEquivalentTo("a", "b");
        rig.Inner.Replayed.Single(c => c.Key == "a").Value.Should().Be("2");
    }

    [Fact]
    public async Task A_restore_reads_the_node_list_once_for_all_notes_and_none_when_there_are_no_notes()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Up();
        rig.Inner.ViewReads.Should().Be(0);

        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);
        await rig.Up();

        rig.Inner.ViewReads.Should().Be(1);
        rig.Inner.Replayed.Should().HaveCount(2);
    }

    [Fact]
    public async Task A_hold_verdict_keeps_the_notes_until_a_later_open_view_runs_the_drain()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Hold;

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty();
        rig.Cache.ReplayQueued.Should().Be(1);
        rig.Verdict = ReplayVerdict.Open;
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle();
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_drop_verdict_ends_every_note_and_counts_them()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Drop;

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty();
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Cache.ReplayUnsure.Should().Be(2);
    }

    [Fact]
    public async Task A_view_that_is_not_newer_than_the_restore_holds_the_drain()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.NewViewOnRead = false;

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty("the view on hand was taken before the restore");
        rig.Publish();
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle();
    }

    [Fact]
    public async Task A_clock_sample_older_than_the_restore_holds_the_drain()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.SampleOnRead = false;
        rig.Clock.Advance(TimeSpan.FromSeconds(1));

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty();
        rig.Sample();
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle();
    }

    [Fact]
    public async Task A_note_that_waited_past_the_horizon_is_dropped_and_a_younger_one_is_sent()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>("old", "1", NoPolicy, Ct);
        rig.Clock.Advance(TimeSpan.FromSeconds(40));
        await rig.Cache.SetAsync<string>("young", "1", NoPolicy, Ct);
        rig.Clock.Advance(TimeSpan.FromSeconds(20));

        await rig.Up();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == "young");
        rig.Cache.ReplayExpired.Should().Be(1);
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task The_age_of_a_note_is_the_monotonic_time_so_a_clock_that_steps_ahead_does_not_age_it()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Clock.Advance(TimeSpan.FromSeconds(10));
        rig.Clock.StepUtc(TimeSpan.FromMinutes(5));

        await rig.Up();

        rig.Cache.ReplayExpired.Should().Be(0);
        rig.Cache.ReplaySkewed.Should().Be(1, "the wall clock is no longer where the stamp was taken");
    }

    // A clock that steps and steps back leaves a stamp the sample taken at the drain cannot vouch for: dropped from either side, kept within the cut.
    [Theory]
    [InlineData(1200, true)]
    [InlineData(-1200, true)]
    [InlineData(800, false)]
    [InlineData(-800, false)]
    public async Task A_stamp_taken_on_a_clock_that_was_off_by_more_than_the_cut_is_dropped(long stepMilliseconds, bool dropped)
    {
        using var rig = new Rig();
        rig.Down();
        var step = TimeSpan.FromMilliseconds(stepMilliseconds);
        rig.Clock.StepUtc(step);
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Clock.StepUtc(-step);

        await rig.Up();

        rig.Cache.ReplaySkewed.Should().Be(dropped ? 1 : 0);
        rig.Inner.Replayed.Count.Should().Be(dropped ? 0 : 1);
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Answers))]
    public async Task Each_answer_of_the_tier_completes_or_keeps_the_note(string answerName, bool completes, bool announces, bool dropsLocal)
    {
        var answer = Enum.Parse<ReplayAnswer>(answerName);
        using var rig = new Rig();
        rig.Inner.Answer = _ => answer;
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);

        await rig.Up();

        rig.Cache.ReplayQueued.Should().Be(completes ? 0 : 1);
        rig.Sets.Should().Be(announces ? 1 : 0);
        (await rig.Cache.GetAsync<string>(Key, Ct)).Should().Be(dropsLocal ? null : "v");
    }

    [Fact]
    public async Task A_failed_try_is_sent_again_by_the_next_view_and_lands_once()
    {
        using var rig = new Rig();
        var answers = new Queue<ReplayAnswer>([ReplayAnswer.Failed, ReplayAnswer.Held, ReplayAnswer.Written]);
        rig.Inner.Answer = _ => answers.Dequeue();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        await rig.Up();

        await rig.Retry();
        await rig.Retry();

        rig.Inner.Replayed.Should().HaveCount(3);
        rig.Inner.Replayed.Select(c => c.Stamp).Distinct().Should().HaveCount(1);
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Sets.Should().Be(1);
    }

    [Fact]
    public async Task A_lost_answer_leaves_a_local_copy_that_a_newer_write_replaced()
    {
        using var rig = new Rig();
        rig.Inner.Answer = _ =>
        {
            // The tier goes down again and takes a newer write, which stays local: a dropped copy cannot be read back from the store.
            rig.Down();
            rig.Cache.SetAsync<string>(Key, "newer", NoPolicy, Ct).AsTask().GetAwaiter().GetResult();
            return ReplayAnswer.Lost;
        };
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);

        await rig.Up();

        (await rig.Cache.GetAsync<string>(Key, Ct)).Should().Be("newer");
        rig.Cache.ReplayQueued.Should().Be(1, "the newer write waits for its own replay");
    }

    [Fact]
    public void A_limit_needs_a_tier_that_replays_and_applies_only_to_a_shared_tier()
    {
        using (var peers = new CachePeers(new ManualTimeProvider(Start)) { Replays = false })
        {
            var act = () => peers.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 3 });
            act.Should().Throw<InvalidOperationException>().WithMessage("*WriteStamp*");
        }

        using (var peers = new CachePeers(new ManualTimeProvider(Start)) { Replays = false })
        {
            peers.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 3 }, shared: false).Cache.ReplayQueued.Should().Be(0);
            peers.Add("b", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 0 }).Cache.ReplayQueued.Should().Be(0);
        }
    }

    [Fact]
    public async Task A_set_made_a_minute_into_an_outage_is_noted_and_replays_with_its_own_stamp()
    {
        using var rig = new Rig();
        rig.Down();
        rig.Clock.Advance(TimeSpan.FromSeconds(60));
        var stamp = rig.Ms;
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Cache.ReplayQueued.Should().Be(1);

        await rig.Up();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Stamp == stamp);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_that_fails_after_the_call_is_noted_with_the_stamp_of_the_call(bool background)
    {
        using var rig = new Rig();
        rig.Inner.WritesFail = true;
        rig.Inner.OnWriteFailed = () => rig.Clock.Advance(TimeSpan.FromSeconds(3));
        var stamp = rig.Ms;

        await rig.Cache.SetAsync<string>(Key, "v", background ? BackgroundPolicy : NoPolicy, Ct);
        await CachePeers.BackgroundSettled(rig.Cache);
        await rig.Settled();

        var call = rig.Inner.Replayed.Should().ContainSingle().Subject;
        call.Stamp.Should().Be(stamp, "the call took the stamp, and the failure came 3 seconds later");
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public void A_note_replaces_only_the_note_of_an_older_call()
    {
        static ValueTask<ReplayAnswer> Written(WriteReplay.Note note, CancellationToken token) => new(ReplayAnswer.Written);
        var replay = new WriteReplay(4);
        var older = replay.Take(100, 1);
        var newer = replay.Take(200, 2);

        replay.TryNote(Key, newer, 0, Written).Should().BeTrue();
        replay.TryNote(Key, older, 0, Written).Should().BeTrue("a late note of an older call is not an error");

        replay.Count.Should().Be(1);
        replay.Snapshot().Single().Value.Stamp.Should().Be(200, "the older call came late and did not replace the newer one");

        var other = new WriteReplay(4);
        other.TryNote(Key, other.Take(100, 1), 0, Written);
        other.TryNote(Key, other.Take(200, 2), 0, Written);
        other.Snapshot().Single().Value.Stamp.Should().Be(200, "a newer call replaces an older note");
    }

    [Fact]
    public async Task A_seam_write_and_delete_made_while_the_tier_is_down_are_unknown_and_noted_then_replayed()
    {
        using var rig = new Rig();
        rig.Down();
        var stamp = rig.Ms;
        var expiration = rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30);

        (await rig.Cache.WriteAsync<string>("w", "v", expiration, NoPolicy, Ct)).Should().Be(StoreOutcome.Unknown, "a noted write may still land, so a caller must not write it elsewhere too");
        (await rig.Cache.DeleteAsync<string>("d", Ct)).Should().Be(StoreOutcome.Unknown);
        rig.Cache.ReplayQueued.Should().Be(2);
        await rig.Up();

        rig.Inner.Replayed.Should().HaveCount(2);
        rig.Inner.Replayed.Single(c => c.Key == "w").Should().Match<CachePeers.ReplayCall>(c => !c.Removal && (string?)c.Value == "v" && c.Stamp == stamp);
        rig.Inner.Replayed.Single(c => c.Key == "d").Should().Match<CachePeers.ReplayCall>(c => c.Removal && c.Stamp == stamp);
    }

    [Fact]
    public async Task A_note_whose_replay_throws_before_the_send_ends_and_the_pass_goes_on_to_the_next_note()
    {
        using var rig = new Rig();
        rig.Inner.ReplayThrows = call => call.Key == "a" ? new InvalidOperationException("the value cannot be serialized") : null;
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "v", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "v", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == "b", "a note that cannot be built is not a failed send, and holds no other note back");
        rig.Cache.ReplayQueued.Should().Be(0, "the note that threw is over, and the other was sent");
    }

    [Fact]
    public async Task A_write_in_flight_across_a_drop_view_leaves_no_note()
    {
        using var rig = new Rig();
        rig.Inner.WritesFail = true;
        rig.Inner.OnWriteFailed = () =>
        {
            rig.Verdict = ReplayVerdict.Drop;
            rig.Publish();
        };

        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        await rig.Settled();

        rig.Cache.ReplayQueued.Should().Be(0, "the ticket was taken under an open view, and the note is made under a drop view");
        rig.Cache.ReplayUnsure.Should().Be(0, "no note was kept, so none was dropped by the view");
        rig.Inner.Replayed.Should().BeEmpty();
    }

    [Fact]
    public async Task A_horizon_of_zero_is_warned_about_once_at_the_first_pass()
    {
        var log = new RecordedLogger();
        using var rig = new Rig(logger: log);
        rig.Inner.Horizon = TimeSpan.Zero;
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "v", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "v", NoPolicy, Ct);
        await rig.Up();
        await rig.Cache.SetAsync<string>("c", "v", NoPolicy, Ct);
        rig.Down();
        await rig.Cache.SetAsync<string>("d", "v", NoPolicy, Ct);
        await rig.Up();

        rig.Cache.ReplayExpired.Should().Be(3, "every note ends at its first pass");
        log.Records.Count(r => r.Level == LogLevel.Warning && r.Message.Contains("dropped at its first pass", StringComparison.Ordinal)).Should().Be(1);
    }

    [Fact]
    public async Task A_rehydration_that_the_tier_refuses_makes_no_note()
    {
        using var rig = new Rig();
        var policy = new CachePolicy
        {
            DistributedExpiration = TimeSpan.FromMinutes(10),
            LocalExpiration = TimeSpan.FromMinutes(10),
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.75, BaseCooldown = TimeSpan.FromSeconds(1), MaxCooldown = TimeSpan.FromMinutes(5), TimeoutFraction = 0.5 },
        };
        rig.Peers.Store.WriteQuietly(Key, "old");
        rig.Peers.Store.Remaining[Key] = TimeSpan.FromMinutes(2);
        (await rig.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be("old");
        var generated = 0;
        var refused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Inner.BeforeStampedWrite = () =>
        {
            refused.TrySetResult();
            return Task.FromException(new InvalidOperationException("the tier refused the write"));
        };

        Task<string?> Generate(CancellationToken token)
        {
            Interlocked.Increment(ref generated);
            return Task.FromResult<string?>("new");
        }

        (await rig.Cache.GetOrAddAsync<string>(Key, Generate, policy, Ct)).Should().Be("old");
        await refused.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await CacheWork.CompleteAsync(rig.Cache);
        await rig.Settled();

        generated.Should().Be(1, "the hit is past the threshold, so the value is made again and written");
        rig.Cache.ReplayQueued.Should().Be(0, "a rehydration is a refill of a value the tier already holds, and a replay of it could write over a newer write");
        rig.Inner.Replayed.Should().BeEmpty("a note would have been sent again at once, the tier being up");
    }

    [Fact]
    public async Task Two_restores_with_one_tick_between_them_do_not_replay_on_the_view_and_sample_of_the_first()
    {
        using var rig = new Rig();
        rig.Clock.Advance(TimeSpan.FromSeconds(1));
        rig.NewViewOnRead = false;
        rig.SampleOnRead = false;
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Hold;
        await rig.Up();
        rig.Down();
        rig.Verdict = ReplayVerdict.Open;
        rig.Publish();
        rig.Clock.Advance(TimeSpan.FromSeconds(1));
        rig.Sample();
        rig.Clock.Advance(TimeSpan.FromSeconds(1));

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty("the view and the sample were taken before the second restore");
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle("one tick since the second restore is enough");
    }

    [Fact]
    public async Task A_seam_write_that_is_not_noted_stays_not_sent()
    {
        using var rig = new Rig(limit: 1);
        rig.Down();
        await rig.Cache.SetAsync<string>("first", "v", NoPolicy, Ct);
        var expiration = rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30);

        (await rig.Cache.WriteAsync<string>("second", "v", expiration, NoPolicy, Ct)).Should().Be(StoreOutcome.NotSent, "the queue is full");
        rig.Verdict = ReplayVerdict.Hold;
        rig.Publish();
        (await rig.Cache.DeleteAsync<string>("first", Ct)).Should().Be(StoreOutcome.NotSent, "a held verdict keeps no note");
        (await rig.Cache.WriteAsync<string>("third", "v", expiration, new CachePolicy(), Ct)).Should().Be(StoreOutcome.NotSent, "a write with a policy is not kept");
    }

    [Fact]
    public async Task A_seam_write_the_connected_tier_did_not_take_is_noted_and_replayed()
    {
        using var rig = new Rig();
        rig.Inner.MigrationOutcome = StoreOutcome.NotSent;
        var stamp = rig.Ms;

        (await rig.Cache.WriteAsync<string>(Key, "v", rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30), NoPolicy, Ct)).Should().Be(StoreOutcome.Unknown);
        await rig.Settled();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == Key && c.Stamp == stamp && (string?)c.Value == "v");
    }

    [Fact]
    public async Task A_seam_delete_the_connected_tier_did_not_take_is_noted_and_replayed()
    {
        using var rig = new Rig();
        rig.Inner.MigrationOutcome = StoreOutcome.NotSent;
        var stamp = rig.Ms;

        (await rig.Cache.DeleteAsync<string>(Key, Ct)).Should().Be(StoreOutcome.Unknown);
        await rig.Settled();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == Key && c.Removal && c.Stamp == stamp);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_noted_seam_write_keeps_no_local_copy(bool down)
    {
        using var rig = new Rig();
        await rig.Cache.SetAsync<string>(Key, "old", NoPolicy, Ct);
        rig.Peers.Store.RemoveQuietly(Key);
        (await rig.Cache.GetAsync<string>(Key, Ct)).Should().Be("old", "the local copy is all that is left of it");
        if (down)
        {
            rig.Down();
        }
        else
        {
            rig.Inner.MigrationOutcome = StoreOutcome.NotSent;
        }

        (await rig.Cache.WriteAsync<string>(Key, "new", rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30), NoPolicy, Ct)).Should().Be(StoreOutcome.Unknown);

        (await rig.Cache.GetAsync<string>(Key, Ct)).Should().BeNull("the write is noted, so the old local copy must not outlive it");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_seam_write_with_a_policy_is_not_noted_under_an_open_view(bool down)
    {
        using var rig = new Rig();
        if (down)
        {
            rig.Down();
        }
        else
        {
            rig.Inner.MigrationOutcome = StoreOutcome.NotSent;
        }

        var outcome = await rig.Cache.WriteAsync<string>(Key, "v", rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30), new CachePolicy(), Ct);

        outcome.Should().Be(StoreOutcome.NotSent, "a write under a group's write format would replay after its lease ended");
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_seam_write_or_delete_made_while_down_under_a_held_view_replaces_the_older_note(bool delete)
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "old", NoPolicy, Ct);
        rig.Cache.ReplayQueued.Should().Be(1);
        rig.Verdict = ReplayVerdict.Hold;
        rig.Publish();

        var outcome = delete
            ? await rig.Cache.DeleteAsync<string>(Key, Ct)
            : await rig.Cache.WriteAsync<string>(Key, "new", rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30), NoPolicy, Ct);

        outcome.Should().Be(StoreOutcome.NotSent, "a held view gives no ticket");
        rig.Cache.ReplayQueued.Should().Be(0, "the later call ended the older note, so the older value cannot replay over it");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_seam_write_or_delete_the_tier_committed_ends_the_older_note_of_its_key(bool delete)
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "old", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Hold;
        await rig.Up();
        rig.Cache.ReplayQueued.Should().Be(1, "the verdict holds the note");

        if (delete)
        {
            (await rig.Cache.DeleteAsync<string>(Key, Ct)).Should().Be(StoreOutcome.Committed);
        }
        else
        {
            (await rig.Cache.WriteAsync<string>(Key, "new", rig.Clock.GetUtcNow() + TimeSpan.FromMinutes(30), NoPolicy, Ct)).Should().Be(StoreOutcome.Committed);
        }

        rig.Cache.ReplayQueued.Should().Be(0, "the older note would write over what the tier now holds");
    }

    [Fact]
    public async Task A_drop_view_drops_the_notes_while_the_tier_is_still_down()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Drop;
        rig.Publish();

        rig.Inner.RaiseView();

        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Cache.ReplayUnsure.Should().Be(1);
        rig.Verdict = ReplayVerdict.Open;
        await rig.Up();
        rig.Inner.Replayed.Should().BeEmpty("the node that deletes outright may have left by the next view");
    }

    [Fact]
    public async Task A_drop_view_that_comes_during_a_pass_stops_the_next_send_and_drops_the_rest()
    {
        using var rig = new Rig();
        rig.Inner.Answer = _ =>
        {
            rig.Verdict = ReplayVerdict.Drop;
            rig.Publish();
            return ReplayAnswer.Written;
        };
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == "a");
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Cache.ReplayUnsure.Should().Be(1);
    }

    [Theory]
    [InlineData("limit zero")]
    [InlineData("hold")]
    public void A_write_with_no_ticket_allocates_nothing_to_note(string reason)
    {
        using var rig = new Rig(limit: reason == "limit zero" ? 0 : 8);
        if (reason == "hold")
        {
            rig.Verdict = ReplayVerdict.Hold;
            rig.Publish();
        }

        var policy = new CachePolicy();
        var options = default(CacheEntryOptions);
        var cache = rig.Cache;
        for (var i = 0; i < 200; i++)
        {
            cache.NoteSet<string>(options, "v", policy, cache.TakeTicket());
            cache.NoteRemoval<string>(options, cache.TakeTicket());
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            cache.NoteSet<string>(options, "v", policy, cache.TakeTicket());
            cache.NoteRemoval<string>(options, cache.TakeTicket());
        }

        (GC.GetAllocatedBytesForCurrentThread() - before).Should().Be(0);
    }

    [Theory]
    [InlineData("SetThroughTiersPlainAsync")]
    [InlineData("SetCoreAnchoredPlainAsync")]
    [InlineData("RemoveThroughTiersPlainAsync")]
    [InlineData("WritePlainAsync")]
    [InlineData("DeletePlainAsync")]
    public void The_bodies_a_cache_with_no_notes_runs_hold_no_ticket_in_their_state(string method)
    {
        static bool HoldsTicket(string name) => typeof(MultilayerCache)
            .GetNestedTypes(BindingFlags.NonPublic)
            .Single(t => t.Name.StartsWith($"<{name}>d__", StringComparison.Ordinal))
            .GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
            .Any(f => f.FieldType == typeof(WriteReplay.Ticket));

        HoldsTicket(method).Should().BeFalse("a ticket local that lives across an await is a field of the state machine, and costs every call");
        HoldsTicket(method.Replace("Plain", "Noted", StringComparison.Ordinal)).Should().BeTrue("the check must see a ticket where one is kept");
        typeof(MultilayerCache).GetNestedTypes(BindingFlags.NonPublic).Should().NotContain(t => t.Name.StartsWith($"<{method.Replace("Plain", string.Empty, StringComparison.Ordinal)}>d__", StringComparison.Ordinal), "the entry point only picks a body, so it adds no state machine of its own");
    }

    [Fact]
    public void The_horizon_is_not_read_when_the_cache_is_built()
    {
        using var peers = new CachePeers(new ManualTimeProvider(Start)) { Replays = true, ReplayHorizonThrows = true };

        var act = () => peers.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 3 });

        act.Should().NotThrow("the horizon needs the connection, which a cache built while the tier is down has not got");
    }

    [Fact]
    public async Task A_horizon_that_cannot_be_read_keeps_the_notes_for_a_later_pass()
    {
        using var rig = new Rig();
        rig.Inner.HorizonThrows = true;
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty();
        rig.Cache.ReplayQueued.Should().Be(1);
        rig.Inner.HorizonThrows = false;
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle();
    }

    [Fact]
    public async Task A_horizon_of_zero_expires_every_note()
    {
        using var rig = new Rig();
        rig.Inner.Horizon = TimeSpan.Zero;
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Should().BeEmpty();
        rig.Cache.ReplayExpired.Should().Be(1);
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_note_that_lands_right_after_a_restore_drains_on_a_view_read_for_that_restore()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Up();
        rig.Inner.ViewReads.Should().Be(0, "there was nothing to replay");

        rig.Inner.WritesFail = true;
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);
        await rig.Settled();

        rig.Inner.ViewReads.Should().Be(1, "the marks of the restore are set whether or not a note waited");
        rig.Inner.Replayed.Should().ContainSingle();
    }

    [Fact]
    public async Task A_restore_that_comes_during_the_read_of_the_view_asks_for_no_second_read_and_waits_for_a_newer_view()
    {
        using var rig = new Rig();
        var restored = false;
        rig.Inner.OnReadView = () =>
        {
            rig.Publish();
            rig.Sample();
            if (!restored)
            {
                restored = true;
                rig.Down();
                rig.Inner.IsConnected = true;
            }

            return Task.CompletedTask;
        };
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "v", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.ViewReads.Should().Be(1);
        rig.Inner.Replayed.Should().BeEmpty("the view read is not newer than the second restore");
        rig.Cache.ReplayQueued.Should().Be(1);
        await rig.Retry();
        rig.Inner.Replayed.Should().ContainSingle();
        rig.Inner.ViewReads.Should().Be(1);
    }

    [Fact]
    public async Task A_connected_set_if_changed_ends_the_note_of_its_key()
    {
        using var rig = new Rig();
        rig.Down();
        await rig.Cache.SetAsync<string>(Key, "old", NoPolicy, Ct);
        rig.Verdict = ReplayVerdict.Hold;
        await rig.Up();
        rig.Cache.ReplayQueued.Should().Be(1);

        await rig.Cache.SetIfChangedAsync<string>(Key, "old", StringComparer.Ordinal, TimeSpan.FromMinutes(5), NoPolicy, Ct);

        rig.Cache.ReplayQueued.Should().Be(0, "a later unchanged write is the key's newest, and the older note must not win over it");
    }

    [Fact]
    public async Task A_note_replaced_during_a_pass_is_not_sent_from_the_snapshot()
    {
        using var rig = new Rig();
        rig.Inner.Answer = call =>
        {
            if (call.Key == "a")
            {
                rig.Cache.SetAsync<string>("b", "newer", NoPolicy, Ct).AsTask().GetAwaiter().GetResult();
            }

            return ReplayAnswer.Written;
        };
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Select(c => c.Key).Should().Equal("a");
        rig.Cache.ReplayQueued.Should().Be(0, "the connected set of b ended its note");
    }

    [Fact]
    public async Task A_pass_stops_at_the_first_try_that_failed()
    {
        using var rig = new Rig();
        rig.Inner.Answer = _ => ReplayAnswer.Failed;
        rig.Down();
        await rig.Cache.SetAsync<string>("a", "1", NoPolicy, Ct);
        await rig.Cache.SetAsync<string>("b", "1", NoPolicy, Ct);

        await rig.Up();

        rig.Inner.Replayed.Should().ContainSingle();
        rig.Cache.ReplayQueued.Should().Be(2);
    }

    [Fact]
    public async Task Disposing_the_cache_removes_its_handler_of_the_view()
    {
        using var rig = new Rig();
        rig.Inner.ViewHandlers.Should().Be(1);

        await rig.Cache.DisposeAsync();

        rig.Inner.ViewHandlers.Should().Be(0);
    }

    [Fact]
    public async Task An_anchored_set_made_while_the_tier_is_down_is_noted_with_its_own_stamp_and_sent_again()
    {
        using var rig = new Rig();
        rig.Inner.TakesAnchor = true;
        rig.Down();
        var stamp = rig.Ms;

        await rig.Cache.SetAsync<string>(Key, "v", Start.AddMinutes(5), NoPolicy, Ct);

        rig.Cache.ReplayQueued.Should().Be(1);
        await rig.Up();
        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == Key && c.Stamp == stamp && (string?)c.Value == "v");
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task An_anchored_set_the_tier_refused_is_noted_and_one_it_took_is_not()
    {
        using var rig = new Rig();
        rig.Inner.TakesAnchor = true;
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Inner.ReplayGate = open.Task;

        await rig.Cache.SetAsync<string>(Key, "took", Start.AddMinutes(5), NoPolicy, Ct);
        rig.Cache.ReplayQueued.Should().Be(0);
        rig.Inner.WritesFail = true;
        await rig.Cache.SetAsync<string>("refused", "v", Start.AddMinutes(5), NoPolicy, Ct);

        rig.Cache.ReplayQueued.Should().Be(1, "only the refused set was kept");
        open.SetResult();
        await rig.Settled();
        rig.Inner.Replayed.Should().ContainSingle(c => c.Key == "refused");
    }

    [Fact]
    public async Task An_anchored_background_set_is_made_as_before_with_notes_kept()
    {
        using var rig = new Rig();
        rig.Inner.TakesAnchor = true;

        (await rig.Cache.SetAsync<string>(Key, "v", Start.AddMinutes(5), BackgroundPolicy, Ct)).Should().BeTrue();
        await CacheWork.CompleteAsync(rig.Cache);

        rig.Cache.ReplayQueued.Should().Be(0);
    }

    private sealed class Rig : IDisposable
    {
        private long _generation;

        public Rig(int limit = 8, ILogger? logger = null)
        {
            Clock = new ManualTimeProvider(Start);
            Peers = new CachePeers(Clock) { Replays = true };
            Stamps = new WriteStampClock(Clock, TimeSpan.FromHours(1));
            Node = Peers.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = limit }, logger: logger);
            Inner.StampClock = Stamps;
            Inner.StampNow = () => Ms;
            Inner.OnReadView = () =>
            {
                if (NewViewOnRead)
                {
                    Publish();
                }

                if (SampleOnRead)
                {
                    Sample();
                }

                return Task.CompletedTask;
            };
            Publish();
            Sample();
        }

        public ManualTimeProvider Clock { get; }

        public CachePeers Peers { get; }

        public WriteStampClock Stamps { get; }

        public CachePeers.Node Node { get; }

        public MultilayerCache Cache => Node.Cache;

        public CachePeers.NodeInner Inner => Node.Inner;

        public ReplayVerdict Verdict { get; set; } = ReplayVerdict.Open;

        public bool NewViewOnRead { get; set; } = true;

        public bool SampleOnRead { get; set; } = true;

        public long Ms => Clock.GetUtcNow().ToUnixTimeMilliseconds();

        public int Sets => Node.Published.Count(e => e.Type == KnownEventTypes.CacheSet);

        public int Removals => Node.Published.Count(e => e.Type == KnownEventTypes.CacheRemoved);

        public void Publish() => Inner.ReplayView = new ReplayView(Verdict, ++_generation);

        public void Sample() => Stamps.Observe(Ms, Ms, Ms);

        public void Down() => Inner.IsConnected = false;

        public async Task Up()
        {
            Inner.IsConnected = true;
            await Settled();
        }

        // The scheduled view, as the service takes it: a newer view, a sample and the verdict.
        public async Task Retry()
        {
            Publish();
            Sample();
            Inner.RaiseView();
            await Settled();
        }

        public async Task Settled()
        {
            Task drain;
            do
            {
                drain = Cache.ReplayDrain;
                await drain.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            }
            while (!ReferenceEquals(drain, Cache.ReplayDrain));
        }

        public void Dispose() => Peers.Dispose();
    }
}
