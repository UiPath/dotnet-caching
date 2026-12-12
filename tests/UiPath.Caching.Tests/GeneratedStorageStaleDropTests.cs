using Microsoft.Extensions.Logging;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>The removal of the expired copy a value kept nowhere leaves behind: which policies run it, which token it takes, and what a node does with a copy it could not remove while the tier was down.</summary>
public sealed class GeneratedStorageStaleDropTests
{
    private const string Generated = "g";
    private const string Old = "old";
    private const string Newer = "newer";
    private const int Cap = 1024;

    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy Policy = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public static TheoryData<bool?, bool?, bool> Policies() => new()
    {
        { true, true, true },
        { true, false, false },
        { true, null, false },
        { false, true, false },
        { null, true, false },
        { null, null, false },
    };

    [Theory]
    [MemberData(nameof(Policies))]
    public async Task The_expired_copy_is_removed_only_under_a_policy_that_keeps_one_in_the_shared_tier(bool? failSafe, bool? distributed, bool removed)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var policy = new CachePolicy { FailSafeEnabled = failSafe, FailSafeDistributedEnabled = distributed, FailSafeCooldown = TimeSpan.Zero };

        (await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), policy, Ct)).Should().Be(Generated);

        peers.Store.Stale.ContainsKey(Key.Name).Should().Be(!removed);
        node.Inner.DropTokensCancelled.Count.Should().Be(removed ? 1 : 0, "a policy with no expired copy costs no read of the master");
    }

    [Fact]
    public async Task The_removal_takes_the_token_of_the_run_when_the_starter_cancelled_and_a_caller_that_joined_still_waits()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        using var leaving = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<GeneratedValue<string>>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<GeneratedValue<string>> Generate(CancellationToken token)
        {
            started.TrySetResult();
            return release.Task;
        }

        var starter = node.Cache.GetOrAddWithExpirationAsync<string>(Key, Generate, Policy, leaving.Token).AsTask();
        await started.Task;
        var joiner = node.Cache.GetOrAddWithExpirationAsync<string>(Key, Generate, Policy, Ct).AsTask();
        await leaving.CancelAsync();
        await starter.Invoking(t => t).Should().ThrowAsync<OperationCanceledException>();

        release.SetResult(KeptInMemory());

        (await joiner).Should().Be(Generated);
        peers.Store.Stale.ContainsKey(Key.Name).Should().BeFalse("the removal ran for the caller that still waited");
        node.Inner.DropTokensCancelled.Should().Equal(false);
    }

    [Fact]
    public async Task A_copy_that_a_value_kept_while_the_tier_was_down_could_not_remove_is_refused_when_the_tier_returns()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;

        (await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct)).Should().Be(Generated);
        peers.Store.Stale.ContainsKey(Key.Name).Should().BeTrue("the tier cannot be asked while it reads as down");
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the copy is older than the value the source gave, so no fallback serves it");
    }

    [Fact]
    public async Task A_copy_is_the_fallback_of_a_failing_generator_when_no_value_overtook_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);

        (await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct)).Should().Be(Old, "the copy is the fallback of a generator that fails");
    }

    [Fact]
    public async Task A_copy_written_after_the_value_kept_while_the_tier_was_down_is_adopted()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));
        peers.Store.Stale[Key.Name] = (Newer, _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromSeconds(59));

        (await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct)).Should().Be(Newer);
    }

    [Fact]
    public async Task A_copy_the_removal_failed_to_take_is_refused_while_the_tier_is_up()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.DropFails = new IOException("master unreachable");

        (await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct)).Should().Be(Generated, "the caller keeps its value when the removal fails");
        peers.Store.Stale.ContainsKey(Key.Name).Should().BeTrue();
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the copy is older than the value the source gave, so no fallback serves it");
    }

    [Fact]
    public async Task A_refusal_lasts_until_the_note_is_removed_not_until_it_ends()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        var brief = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromSeconds(30) };
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), brief, Ct);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromMinutes(1));
        var longer = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromHours(1) };

        var refused = async () => await node.Cache.GetOrAddAsync<string>(Key, Throwing, longer, Ct);

        await refused.Should().ThrowAsync<InvalidOperationException>("the note ended but nothing removed it, and the copy is older than the value");
        node.Cache.StaleDropNoteCount.Should().Be(1);

        node.Inner.IsConnected = false;
        node.Inner.IsConnected = true;

        node.Cache.StaleDropNoteCount.Should().Be(0, "the tier coming back removed the note that ended");
        (await node.Cache.GetOrAddAsync<string>(Key, Throwing, longer, Ct)).Should().Be(Old, "with the note gone a reader that allows the copy adopts it");
    }

    [Fact]
    public async Task A_key_that_is_already_noted_is_updated_at_the_cap_and_a_new_key_is_not_noted()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        for (var i = 0; i < Cap; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        }

        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("past-the-cap"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(Cap, "a new key is not noted past the cap");

        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("k0"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(Cap);
        var between = _clock.GetUtcNow() - TimeSpan.FromSeconds(30);
        peers.Store.Stale["k0"] = (Old, between, _clock.GetUtcNow() + TimeSpan.FromHours(1));
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddAsync<string>(new CacheKey("k0"), Throwing, Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the second value is newer than the copy, so the note of the key moved to it");
    }

    [Fact]
    public async Task Notes_that_ended_are_removed_when_the_cap_is_reached_and_when_the_tier_is_back()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var brief = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromSeconds(30) };
        for (var i = 0; i < Cap; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), brief, Ct);
        }

        _clock.Advance(TimeSpan.FromSeconds(31));
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("next"), _ => Task.FromResult(KeptInMemory()), brief, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1, "the notes that ended made room for the new key");

        _clock.Advance(TimeSpan.FromSeconds(31));
        node.Cache.StaleDropNoteCount.Should().Be(1);
        node.Inner.IsConnected = true;
        node.Cache.StaleDropNoteCount.Should().Be(0, "a note that ended is removed when the tier is back");
    }

    [Fact]
    public async Task A_refused_copy_is_noted_as_read_so_a_later_fill_of_the_key_is_announced()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));
        var announced = node.Published.Count;

        (await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>(Newer), Policy, Ct)).Should().Be(Newer, "the refused copy is no answer, so the generator runs");

        node.Published.Skip(announced).Should().NotBeEmpty("peers may have adopted the copy this read refused, so the fill that replaces it tells them");
    }

    [Fact]
    public async Task Notes_past_the_cap_are_not_made_and_the_first_one_is_logged_once()
    {
        var logger = Substitute.For<ILogger>();
        logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock, logger: logger);
        node.Inner.IsConnected = false;
        for (var i = 0; i < Cap + 2; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        }

        node.Cache.StaleDropNoteCount.Should().Be(Cap);
        logger.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(ILogger.Log) && call.GetArguments()[1] is EventId { Name: "LogStaleDropNotesFull" })
            .Should().Be(1, "the first key past the cap is reported, and the next ones are not");
    }

    [Fact]
    public async Task A_note_that_ended_since_the_last_scan_frees_its_slot_for_the_next_key_at_once()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var brief = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromMilliseconds(100) };
        for (var i = 0; i < Cap - 1; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        }

        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("short"), _ => Task.FromResult(KeptInMemory()), brief, Ct);
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("refused"), _ => Task.FromResult(KeptInMemory()), brief, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(Cap, "the cap is full and no note has ended, so the key is refused");

        _clock.Advance(TimeSpan.FromMilliseconds(200));
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("next"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        var other = new CacheKey("other");
        peers.Store.Stale[other.Name] = (Old, _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromHours(1));
        node.Inner.IsConnected = true;

        node.Cache.StaleDropNoteCount.Should().Be(Cap, "the ended notes made room, so the key has its own note");
        (await node.Cache.GetOrAddAsync<string>(other, Throwing, Policy, Ct)).Should().Be(Old, "the key past the cap was noted, so no refusal of every copy is left over");
    }

    [Fact]
    public async Task A_note_that_ends_before_every_other_note_still_frees_its_slot_after_a_prune_at_the_cap()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var noted = new List<string>();
        node.Cache.StaleDropNoted = noted.Add;
        static CachePolicy Brief(int milliseconds) => new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromMilliseconds(milliseconds) };
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("first"), _ => Task.FromResult(KeptInMemory()), Brief(100), Ct);
        for (var i = 0; i < Cap - 1; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        }

        _clock.Advance(TimeSpan.FromMilliseconds(200));
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("short"), _ => Task.FromResult(KeptInMemory()), Brief(50), Ct);
        _clock.Advance(TimeSpan.FromMilliseconds(100));
        await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey("next"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);

        noted.Should().Contain("short", "the first prune freed the slot of the ended note");
        noted.Should().Contain("next", "the note of the short key ended before every other, so its slot is freed for the next key");
        node.Cache.StaleDropNoteCount.Should().Be(Cap);
    }

    [Fact]
    public async Task A_note_made_after_a_read_began_is_not_ended_by_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var cache = node.Cache;
        var began = cache.StaleDropNow();
        _clock.Advance(TimeSpan.FromSeconds(1));
        cache.OweStaleDrop(Key.Name, Policy);

        cache.ClearStaleDrop(Key.Name, began);
        cache.StaleDropNoteCount.Should().Be(1, "the note is for a value made after the read began, which the read may not cover");

        cache.ClearStaleDrop(Key.Name, cache.StaleDropNow());
        cache.StaleDropNoteCount.Should().Be(0);
    }

    [Fact]
    public async Task A_note_lasts_as_long_as_the_stale_age_even_when_it_is_huge()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var huge = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.MaxValue };
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), huge, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1);

        _clock.Advance(TimeSpan.FromDays(400));
        node.Inner.IsConnected = true;

        node.Cache.StaleDropNoteCount.Should().Be(1, "the policy lets a copy be served that long, so its note is not cut at a week");
    }

    [Fact]
    public async Task The_key_past_the_cap_is_refused_a_stale_copy_and_does_not_adopt_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        for (var i = 0; i < Cap + 1; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        }

        node.Cache.StaleDropNoteCount.Should().Be(Cap, "the 1025th key has no note");
        var last = new CacheKey($"k{Cap}");
        peers.Store.Stale[last.Name] = (Old, _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromHours(1));
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddAsync<string>(last, Throwing, Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("with the cap full, a copy of a key that has no note is refused as well");
    }

    [Fact]
    public async Task The_refusal_past_the_cap_ends_with_the_stale_age_of_the_key_it_could_not_note()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var brief = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromSeconds(30) };
        for (var i = 0; i < Cap + 1; i++)
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(new CacheKey($"k{i}"), _ => Task.FromResult(KeptInMemory()), brief, Ct);
        }

        _clock.Advance(TimeSpan.FromSeconds(31));
        var last = new CacheKey($"k{Cap}");
        peers.Store.Stale[last.Name] = (Old, _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromHours(1));
        node.Inner.IsConnected = true;

        (await node.Cache.GetOrAddAsync<string>(last, Throwing, brief, Ct)).Should().Be(Old, "no copy of that key could be older than its stale age now");
    }

    [Fact]
    public async Task A_removal_that_is_confirmed_ends_the_note_of_the_key()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);

        peers.Store.Stale.ContainsKey(Key.Name).Should().BeFalse("the second value removed the copy");
        node.Cache.StaleDropNoteCount.Should().Be(0, "the copy is gone, so its note frees the slot");
    }

    [Fact]
    public async Task A_value_read_from_the_shared_tier_ends_the_note_of_the_key()
    {
        // No event is delivered, so no peer refresh reads the key: this call is the only reader.
        using var peers = new CachePeers { StaleCopies = true, AutoDeliver = false };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1);
        node.Inner.IsConnected = true;
        await peers.Add("b", clock: _clock, localClock: _clock).Cache.SetAsync(Key, Newer, Lifetime * 10, Ct);
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        (await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct)).Should().Be(Newer);

        node.Cache.StaleDropNoteCount.Should().Be(0, "a value Redis holds has replaced the copy the note refused");
    }

    [Fact]
    public async Task A_peer_refresh_that_reads_a_value_ends_the_note_of_the_key()
    {
        var telemetry = new Telemetry.RecordingTelemetryProvider();
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", telemetry: telemetry, clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1);
        node.Inner.IsConnected = true;

        await peers.Add("b", clock: _clock, localClock: _clock).Cache.SetAsync(Key, Newer, Lifetime * 10, Ct);
        await CachePeers.Reported(node.Cache, telemetry, 1);

        node.Cache.StaleDropNoteCount.Should().Be(0, "the refresh read the value that replaced the copy, whichever of the call and the refresh reads it first");
    }

    [Fact]
    public async Task A_fill_that_lost_to_a_live_value_of_a_peer_takes_no_note()
    {
        using var peers = new CachePeers { StaleCopies = true, AutoDeliver = false };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var peer = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var stored = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };

        // The peer's value lands between the read and the fill, so the fill finds the key taken.
        await node.Cache.GetOrAddWithExpirationAsync<string>(
            Key,
            async _ =>
            {
                await peer.Cache.SetAsync(Key, Newer, Lifetime, Ct);
                return stored;
            },
            Policy,
            Ct);

        node.Cache.StaleDropNoteCount.Should().Be(0, "a live value of a peer replaced the copy, so nothing refuses it");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task A_value_stored_in_both_tiers_that_skips_fail_safe_is_noted_only_when_the_shared_write_did_not_happen(bool tierDown, bool noted)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = !tierDown;
        var stored = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };

        (await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(stored), Policy, Ct)).Should().Be(Generated);

        (node.Cache.StaleDropNoteCount == 1).Should().Be(noted);
    }

    [Fact]
    public async Task A_copy_a_both_value_that_skips_fail_safe_did_not_replace_is_refused()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        var stored = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(stored), Policy, Ct);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));

        var act = async () => await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>("the copy is older than the value the source gave, which was not written over it");
    }

    [Fact]
    public async Task A_null_that_is_not_cached_and_skips_fail_safe_leaves_the_copy_noted()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var nothing = new GeneratedValue<string>(null, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };

        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(nothing), Policy, Ct);

        node.Cache.StaleDropNoteCount.Should().Be(1, "nothing was written over the copy");
    }

    [Fact]
    public async Task A_cache_that_adopts_no_copy_makes_no_note()
    {
        using var peers = new CachePeers { StaleCopies = false };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;

        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);

        node.Cache.StaleDropNoteCount.Should().Be(0, "no read of this cache can adopt a copy, so no note is read");
    }

    [Fact]
    public async Task The_count_of_notes_stays_exact_when_notes_are_made_and_ended_by_many_threads()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var cache = node.Cache;
        const int Names = 16;

        await Parallel.ForAsync(0, 8, Ct, (thread, _) =>
        {
            var random = new Random(thread);
            for (var i = 0; i < 20000; i++)
            {
                var name = "r" + random.Next(Names);
                if (random.Next(2) == 0)
                {
                    cache.OweStaleDrop(name, Policy);
                }
                else
                {
                    cache.ClearStaleDrop(name, cache.StaleDropNow());
                }
            }

            return ValueTask.CompletedTask;
        });

        cache.StaleDropNoteCount.Should().Be(cache.StaleDropEntries, "every note made and removed counted once");
    }

    [Fact]
    public void The_earliest_end_gate_holds_the_earliest_end_of_the_notes_that_remain_after_a_scan()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        var cache = node.Cache;
        static CachePolicy Brief(int seconds) => new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = TimeSpan.FromSeconds(seconds) };
        var start = cache.StaleDropNow();
        cache.StaleDropEarliestEnd.Should().Be(long.MaxValue, "no note is made");

        cache.OweStaleDrop("long", Brief(30));
        cache.OweStaleDrop("short", Brief(10));
        cache.StaleDropEarliestEnd.Should().Be(start + TimeSpan.FromSeconds(10).Ticks, "a note lowers the gate to its end");

        _clock.Advance(TimeSpan.FromSeconds(15));
        node.Inner.IsConnected = true;
        cache.StaleDropEarliestEnd.Should().Be(start + TimeSpan.FromSeconds(30).Ticks, "the scan removed the note that ended and left the end of the one that remains");

        _clock.Advance(TimeSpan.FromSeconds(20));
        node.Inner.IsConnected = true;
        cache.StaleDropEarliestEnd.Should().Be(long.MaxValue, "no note remains, so no scan has anything to free");
    }

    [Fact]
    public async Task A_fill_that_adopts_a_live_value_of_a_peer_ends_the_note_made_before_the_fill_began()
    {
        using var peers = new CachePeers { StaleCopies = true, AutoDeliver = false };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var peer = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Cache.StaleDropNoteCount.Should().Be(1);
        node.Inner.IsConnected = true;
        _clock.Advance(Lifetime + TimeSpan.FromSeconds(1));
        var stored = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };

        // The copy is refused by its note, so the read misses; the peer's value lands before the fill, which adopts it.
        var result = await node.Cache.GetOrAddWithExpirationAsync<string>(
            Key,
            async _ =>
            {
                await peer.Cache.SetAsync(Key, Newer, Lifetime, Ct);
                return stored;
            },
            Policy,
            Ct);

        result.Should().Be(Newer, "the fill lost to the value of the peer and adopted it");
        node.Cache.StaleDropNoteCount.Should().Be(0, "the value of the peer replaced the copy the note refused, so an adopted fill ends the note");
    }

    [Fact]
    public async Task A_note_made_after_a_confirmed_removal_began_is_not_ended_by_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.DuringDrop = NoteLater(node);

        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);

        node.Cache.StaleDropNoteCount.Should().Be(1, "the note is for a value made after the removal began, which the removal may not cover");
    }

    [Fact]
    public async Task A_note_made_after_a_shared_write_began_is_not_ended_by_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        node.Inner.DuringFill = NoteLater(node);
        var stored = new GeneratedValue<string>(Generated, _clock.GetUtcNow() + Lifetime) { SkipFailSafe = true };

        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(stored), Policy, Ct);

        node.Cache.StaleDropNoteCount.Should().Be(1, "the note is for a value made after the write began, which the write may not cover");
    }

    [Fact]
    public async Task A_note_made_after_a_read_of_the_shared_tier_began_is_not_ended_by_it()
    {
        using var peers = new CachePeers { StaleCopies = true, AutoDeliver = false };
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        await peers.Add("b", clock: _clock, localClock: _clock).Cache.SetAsync(Key, Newer, Lifetime * 10, Ct);
        node.Inner.DuringRead = NoteLater(node);

        (await node.Cache.GetOrAddAsync<string>(Key, Throwing, Policy, Ct)).Should().Be(Newer);

        node.Cache.StaleDropNoteCount.Should().Be(1, "the note is for a value made after the read began, which the read may not cover");
    }

    [Fact]
    public async Task A_note_made_after_a_peer_refresh_began_is_not_ended_by_it()
    {
        var telemetry = new Telemetry.RecordingTelemetryProvider();
        using var peers = new CachePeers { StaleCopies = true };
        var node = peers.Add("a", telemetry: telemetry, clock: _clock, localClock: _clock);
        node.Inner.IsConnected = false;
        await node.Cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(KeptInMemory()), Policy, Ct);
        node.Inner.IsConnected = true;
        node.Inner.DuringRead = NoteLater(node);

        await peers.Add("b", clock: _clock, localClock: _clock).Cache.SetAsync(Key, Newer, Lifetime * 10, Ct);
        await CachePeers.Reported(node.Cache, telemetry, 1);

        node.Cache.StaleDropNoteCount.Should().Be(1, "the note renewed during the refresh is for a value the refresh may not cover");
    }

    private static Task<string?> Throwing(CancellationToken token) =>
        Task.FromException<string?>(new InvalidOperationException("down"));

    // The note is made one second after whatever began before the hook runs, once.
    private Action<string> NoteLater(CachePeers.Node node) =>
        name =>
        {
            _clock.Advance(TimeSpan.FromSeconds(1));
            node.Cache.OweStaleDrop(name, Policy);
            node.Inner.DuringRead = null;
            node.Inner.DuringFill = null;
            node.Inner.DuringDrop = null;
        };

    private GeneratedValue<string> KeptInMemory() =>
        new(Generated, _clock.GetUtcNow() + Lifetime) { Storage = GeneratedStorage.MemoryOnly, SkipFailSafe = true };

    private void CopyInTheSharedTier(CachePeers peers) =>
        peers.Store.Stale[Key.Name] = (Old, _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromHours(1));
}
