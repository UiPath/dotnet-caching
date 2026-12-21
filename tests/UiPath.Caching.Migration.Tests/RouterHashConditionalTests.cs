namespace UiPath.Caching.Migration.Tests;

// The conditional hash writes of a routed hash cache: they take the route, the write fence and the key lock of a Set or a Remove, run the condition on the client that holds the hash,
// and a condition that did not hold is an answer: nothing is written and the other client is not asked.
public sealed class RouterHashConditionalTests : RouterTestBase
{
    private const string Guard = "T";

    private static readonly Item Held = new("1");
    private static readonly Item Stale = new("0");

    public static TheoryData<string> Modes => ["library", "source", "bypass"];

    internal Dictionary<string, StoredHash> Hashes { get; } = [];

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_whose_guard_holds_is_applied_by_the_client_of_the_route_and_keeps_the_other_fields(string mode)
    {
        var (node, target, other) = Node(mode);
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Applied);

        Hashes["k"].Fields.Should().Equal(new Dictionary<string, Item?> { [Guard] = Held, ["F"] = new Item("0"), ["D"] = new Item("data") });
        target.ConditionalSets.Should().Be(1);
        target.Writes.Should().Be(0);
        other.ConditionalSets.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_whose_guard_differs_writes_nothing_and_does_not_fall_back_to_the_other_client(string mode)
    {
        var (node, target, other) = Node(mode);
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Stale, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        Hashes["k"].Fields["F"].Should().Be(new Item("1"));
        target.ConditionalSets.Should().Be(1);
        other.ConditionalSets.Should().Be(0, "a condition that did not hold is an answer");
        other.Log.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_on_a_missing_key_or_a_missing_guard_field_is_false_and_creates_nothing(string mode)
    {
        var (node, _, _) = Node(mode);
        Hashes["bare"] = new StoredHash { Fields = new Dictionary<string, Item?> { ["D"] = new Item("data") } };

        (await node.Surface.SetFieldsIfFieldEqualsAsync("none", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        (await node.Surface.SetFieldsIfFieldEqualsAsync("bare", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        Hashes.Keys.Should().BeEquivalentTo("bare");
        Hashes["bare"].Fields.Keys.Should().Equal("D");
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_removal_whose_guard_holds_deletes_the_hash_and_one_whose_guard_differs_keeps_it(string mode)
    {
        var (node, target, other) = Node(mode);
        Seed("k");
        Seed("m");

        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Stale, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        Hashes.Should().ContainKey("k");
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Applied);
        Hashes.Should().NotContainKey("k");
        (await node.Surface.RemoveIfFieldEqualsAsync("gone", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        target.ConditionalRemoves.Should().Be(3);
        target.Removes.Should().Be(0);
        other.ConditionalRemoves.Should().Be(0);
        Hashes.Should().ContainKey("m");
    }

    [Fact]
    public async Task A_conditional_write_the_library_did_not_send_goes_to_the_source_as_a_set_does()
    {
        var (node, library, source) = Node("library");
        Seed("k");
        library.WriteOutcome = WriteOutcome.NotSent;

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Applied);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Applied);

        library.ConditionalSets.Should().Be(1);
        source.ConditionalSets.Should().Be(1);
        source.ConditionalRemoves.Should().Be(1);
        Hashes.Should().NotContainKey("k");
    }

    [Fact]
    public async Task A_conditional_write_of_unknown_outcome_is_not_a_success_and_is_not_replayed_on_the_other_client()
    {
        var (node, library, source) = Node("library");
        Seed("k");
        library.WriteOutcome = WriteOutcome.Unknown;

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Unknown);

        source.ConditionalSets.Should().Be(0, "an unknown outcome is never replayed on the other client");
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_carries_its_deadline_and_one_without_it_leaves_the_lifetime_alone(string mode)
    {
        var (node, target, _) = Node(mode);
        Seed("k");
        var life = TimeSpan.FromMinutes(5);

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), life, Ct)).Should().Be(ConditionalWriteResult.Applied);
        if (mode == "library")
        {
            target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Relative = life }, "a relative life reaches the client as a span, which the client counts when it sends");
        }
        else
        {
            target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, Clock.GetUtcNow() + life), "a source reads the deadline, so the span becomes one when it is sent");
        }

        Hashes["k"].Expiration.Should().Be(Clock.GetUtcNow() + life, "the hash lives that long from the send");
        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("1"), Ct)).Should().Be(ConditionalWriteResult.Applied);
        target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null));
        var deadline = Clock.GetUtcNow() + life;
        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("2"), new HashCacheEntryOptions(ExpireTime: deadline), Ct)).Should().Be(ConditionalWriteResult.Applied);
        target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), "a deadline that was given is sent as it is");
    }

    [Fact]
    public async Task A_conditional_write_waits_for_the_key_lock_like_a_set_and_sees_what_the_set_wrote()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = true;
        library.BeforeWrite = () =>
        {
            if (!first)
            {
                return Task.CompletedTask;
            }

            first = false;
            entered.SetResult();
            return gate.Task;
        };

        // A newer write lands between the reader's read of T and the flush's conditional clear of F.
        var set = node.Surface.SetAsync("k", new Dictionary<string, Item?> { [Guard] = new Item("2") }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        var flush = node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct).AsTask();
        for (var i = 0; i < 50; i++)
        {
            await Task.Yield();
        }


        library.ConditionalSets.Should().Be(0, "the key is locked by the set that is in flight");
        gate.SetResult();

        (await set).Should().BeTrue();
        (await flush).Should().Be(ConditionalWriteResult.ConditionNotMet, "the guard no longer holds");
        Hashes["k"].Fields[Guard].Should().Be(new Item("2"));
        Hashes["k"].Fields["F"].Should().Be(new Item("1"), "the flag the newer write set is not cleared");
    }

    [Fact]
    public async Task A_relative_life_is_counted_from_the_send_so_a_wait_for_the_key_lock_does_not_use_it_up()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = true;
        library.BeforeWrite = () =>
        {
            if (!first)
            {
                return Task.CompletedTask;
            }

            first = false;
            entered.SetResult();
            return gate.Task;
        };
        var life = TimeSpan.FromMinutes(5);

        // A set that does not touch the guard holds the key's lock for longer than the life.
        var set = node.Surface.SetAsync("k", new Dictionary<string, Item?> { ["D"] = new Item("later") }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct).AsTask();
        await entered.Task.WaitAsync(Ct);
        var flush = node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), life, Ct).AsTask();
        for (var i = 0; i < 50; i++)
        {
            await Task.Yield();
        }

        Clock.Advance(life * 2);
        gate.SetResult();

        (await set).Should().BeTrue();
        (await flush).Should().Be(ConditionalWriteResult.Applied, "the life had not started while the call waited, so the merge is not turned into a delete");
        Hashes["k"].Fields["F"].Should().Be(new Item("0"));
        library.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Relative = life });
    }

    [Fact]
    public async Task A_relative_life_that_is_too_long_to_be_a_deadline_keeps_the_lifetime_the_hash_has_as_it_did_before()
    {
        var (node, library, _) = Node("library");
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), TimeSpan.FromDays(4_000_000), Ct)).Should().Be(ConditionalWriteResult.Applied);

        library.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task The_longest_time_to_live_is_an_expiry_taken_off_not_a_finite_life(string mode)
    {
        var (node, target, _) = Node(mode);
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), TimeSpan.MaxValue, Ct)).Should().Be(ConditionalWriteResult.Applied);

        target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Persist = true });
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_token_cancelled_before_the_command_is_handed_to_a_client_answers_unavailable_for_both_writes(string mode)
    {
        var (node, target, other) = Node(mode);
        Seed("k");
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), cancelled.Token)).Should().Be(ConditionalWriteResult.Unavailable);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, cancelled.Token)).Should().Be(ConditionalWriteResult.Unavailable);

        target.ConditionalSets.Should().Be(0);
        target.ConditionalRemoves.Should().Be(0);
        other.Log.Should().BeEmpty();
        Hashes.Should().ContainKey("k");
    }

    [Fact]
    public async Task A_token_cancelled_while_the_command_is_with_a_client_answers_unknown()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        using var cancel = new CancellationTokenSource();
        library.BeforeWrite = () =>
        {
            cancel.Cancel();
            throw new OperationCanceledException(cancel.Token);
        };

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), cancel.Token)).Should().Be(ConditionalWriteResult.Unknown);
    }

    [Fact]
    public async Task A_token_cancelled_after_the_library_did_not_send_answers_unavailable_not_unknown()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        using var cancel = new CancellationTokenSource();
        library.WriteOutcome = WriteOutcome.NotSent;
        library.BeforeWrite = () =>
        {
            cancel.Cancel();
            return Task.CompletedTask;
        };

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), cancel.Token)).Should().Be(ConditionalWriteResult.Unavailable);
    }

    [Fact]
    public async Task A_client_that_is_unavailable_answers_unavailable_for_both_writes()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        library.Failure = new CacheUnavailableException("the library has not started");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Unavailable);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Unavailable);

        Hashes.Should().ContainKey("k");
    }

    [Fact]
    public async Task In_bypass_with_no_source_a_conditional_write_is_not_sent()
    {
        var node = Own(HashTestNode.Create(Clock, CacheName, useLibrary: _ => false, bypass: TestFlag.On, store: Hashes, withoutSource: true));
        node.Router.Start();
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Unavailable);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Unavailable);

        Hashes.Should().ContainKey("k");
        node.Library.ConditionalSets.Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_with_no_expiry_ignores_the_registration_default_and_keeps_the_lifetime(string mode)
    {
        var node = Own(HashTestNode.Create(Clock, CacheName, useLibrary: _ => mode == "library", bypass: mode == "bypass" ? TestFlag.On : null, store: Hashes, defaultExpiry: TimeSpan.FromHours(2)));
        node.Router.Start();
        var target = mode == "library" ? node.Library : node.Source;
        Seed("k");

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Applied);

        target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null));
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_that_asks_for_no_expiry_is_told_apart_from_one_that_names_none(string mode)
    {
        var (node, target, _) = Node(mode);
        Seed("k");
        Hashes["k"].Expiration = Clock.GetUtcNow().AddHours(1);

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), DateTimeOffset.MaxValue, Ct)).Should().Be(ConditionalWriteResult.Applied);

        target.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Persist = true });
        Hashes["k"].Expiration.Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Modes))]
    public async Task A_merge_the_move_state_does_not_support_is_unavailable_writes_nothing_and_does_not_fall_back(string mode)
    {
        var (node, target, other) = Node(mode);
        Seed("k");
        target.ConditionalUnavailable = true;

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Unavailable);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Unavailable);

        Hashes["k"].Fields["F"].Should().Be(new Item("1"));
        other.ConditionalSets.Should().Be(0);
        other.ConditionalRemoves.Should().Be(0);
    }

    [Fact]
    public async Task A_conditional_write_that_neither_client_sent_is_unavailable()
    {
        var (node, library, source) = Node("library");
        Seed("k");
        library.WriteOutcome = WriteOutcome.NotSent;
        source.WriteOutcome = WriteOutcome.NotSent;

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), Ct)).Should().Be(ConditionalWriteResult.Unavailable);
        (await node.Surface.RemoveIfFieldEqualsAsync("k", Guard, Held, Ct)).Should().Be(ConditionalWriteResult.Unavailable);

        Hashes.Should().ContainKey("k");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-3)]
    public async Task A_nonpositive_lifetime_is_rejected_before_any_route_is_chosen(int seconds)
    {
        var (node, library, source) = Node("library");
        Seed("k");

        var act = async () => await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Held, Flag("0"), TimeSpan.FromSeconds(seconds), Ct);

        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
        library.Log.Should().BeEmpty();
        source.Log.Should().BeEmpty();
    }

    [Fact]
    public async Task A_deadline_that_has_elapsed_is_let_through_and_removes_the_hash_when_the_guard_holds()
    {
        var (node, library, _) = Node("library");
        Seed("k");
        Seed("m");
        var past = Clock.GetUtcNow().AddMinutes(-1);

        (await node.Surface.SetFieldsIfFieldEqualsAsync("k", Guard, Stale, Flag("0"), past, Ct)).Should().Be(ConditionalWriteResult.ConditionNotMet);
        Hashes.Should().ContainKey("k");
        (await node.Surface.SetFieldsIfFieldEqualsAsync("m", Guard, Held, Flag("0"), past, Ct)).Should().Be(ConditionalWriteResult.Applied);

        Hashes.Should().NotContainKey("m");
        library.ConditionalSets.Should().Be(0);
        library.ConditionalRemoves.Should().Be(2);
    }

    [Theory]
    [InlineData(" ")]
    [InlineData("\t")]
    [InlineData("")]
    [InlineData("_version_")]
    public async Task A_guard_field_that_is_blank_or_reserved_is_rejected_before_any_client_is_asked(string field)
    {
        var (node, library, source) = Node("library");
        Seed("k");

        var set = async () => await node.Surface.SetFieldsIfFieldEqualsAsync("k", field, Held, Flag("0"), Ct);
        var remove = async () => await node.Surface.RemoveIfFieldEqualsAsync("k", field, Held, Ct);

        await set.Should().ThrowAsync<ArgumentException>();
        await remove.Should().ThrowAsync<ArgumentException>();
        library.Log.Should().BeEmpty();
        source.Log.Should().BeEmpty();
    }

    private static Dictionary<string, Item?> Flag(string value) => new Dictionary<string, Item?> { ["F"] = new Item(value) };

    private void Seed(string key) =>
        Hashes[key] = new StoredHash { Fields = new Dictionary<string, Item?> { [Guard] = Held, ["F"] = new Item("1"), ["D"] = new Item("data") } };

    private (HashTestNode Node, FakeHashBackend Target, FakeHashBackend Other) Node(string mode)
    {
        var node = Own(HashTestNode.Create(Clock, CacheName, useLibrary: _ => mode == "library", bypass: mode == "bypass" ? TestFlag.On : null, store: Hashes));

        // The flag is read at start: without it the first call sees the flag and begins the switch in the background.
        node.Router.Start();
        return mode == "library" ? (node, node.Library, node.Source) : (node, node.Source, node.Library);
    }
}
