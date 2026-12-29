using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The drain switch of a set cache across two instances in copying: forward the old side is the source and the target is the destination, in reverse the other way round.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceSetClientTests(TwoServerFixture fixture)
{
    private const string Key = InstanceSetKit.Key;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_add_goes_to_the_target_instance_only(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();
        (await kit.Client.AddAsync<string>(Key, ["y", "z"], null, Ct)).Should().Be(2);

        (await kit.MembersAsync(kit.Target)).Should().Equal("x", "y", "z");
        (await kit.Db(kit.Other).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
        kit.Plain.Calls.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_add_of_a_member_the_other_instance_holds_writes_nothing_to_the_target(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.AddAsync(kit.Other, "x");

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse();
        (await kit.Client.AddAsync<string>(Key, ["x", "y"], null, Ct)).Should().Be(1, "only y is absent from both instances");

        (await kit.MembersAsync(kit.Other)).Should().Equal("x");
        (await kit.MembersAsync(kit.Target)).Should().Equal("y");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_pop_drains_the_other_instance_before_the_target(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c");

        var first = await kit.Client.PopAsync<string>(Key, 2, null, Ct);

        first.Should().BeEquivalentTo("a", "b");
        (await kit.MembersAsync(kit.Target)).Should().Equal("c");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().Be("c");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeNull();
        (await kit.Client.PopAsync<string>(Key, 3, null, Ct)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reads_take_the_union_of_both_instances(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c");

        (await kit.Client.MembersAsync<string>(Key, null, Ct)).Should().BeEquivalentTo("a", "b", "c");
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(3);
        (await kit.Client.ContainsItemAsync(Key, "a", Ct)).Should().BeTrue();
        (await kit.Client.ContainsItemAsync(Key, "c", Ct)).Should().BeTrue();
        (await kit.Client.ContainsItemAsync(Key, "d", Ct)).Should().BeFalse();
        (await kit.Client.ContainsAsync<string>(Key, Ct)).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_remove_reaches_both_instances(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c", "d");

        (await kit.Client.RemoveItemAsync(Key, "a", Ct)).Should().BeTrue();
        (await kit.Client.RemoveItemsAsync(Key, ["b", "c", "none"], Ct)).Should().Be(2);
        (await kit.MembersAsync(kit.Other)).Should().BeEmpty();
        (await kit.MembersAsync(kit.Target)).Should().Equal("d");

        await kit.AddAsync(kit.Other, "e");
        (await kit.Client.RemoveAsync<string>(Key, Ct)).Should().BeTrue();
        (await kit.Db(kit.Other).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
        (await kit.Db(kit.Target).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
        (await kit.Client.RemoveAsync<string>(Key, Ct)).Should().BeTrue("both instances answered, and neither has the set");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failure_of_the_target_instance_mid_pop_loses_and_duplicates_no_member(bool reverse)
    {
        var failing = false;
        var target = reverse ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, (side, db) => side != target ? db : InterceptingProxy.Wrap(db, (method, _) =>
            failing && method.Name == nameof(IDatabase.SetPopAsync) ? throw DatabaseHooks.Down() : InterceptingProxy.Proceed));
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c", "d");
        failing = true;

        var partial = await kit.Client.PopAsync<string>(Key, 10, null, Ct);

        partial.Should().BeEquivalentTo("a", "b");
        failing = false;
        var rest = await kit.Client.PopAsync<string>(Key, 10, null, Ct);
        rest.Should().BeEquivalentTo("c", "d");
    }

    [Fact]
    public async Task A_pop_goes_on_with_the_target_when_the_source_instance_fails_as_the_other_side()
    {
        var failing = true;
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false, (side, db) => side != RecordSide.Src ? db : InterceptingProxy.Wrap(db, (method, _) =>
            failing && method.Name == nameof(IDatabase.SetPopAsync) ? throw DatabaseHooks.Down() : InterceptingProxy.Proceed));
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c", "d");

        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeOneOf("c", "d");
        (await kit.Client.PopAsync<string>(Key, 10, null, Ct)).Should().HaveCount(1);
        failing = false;
        (await kit.Client.PopAsync<string>(Key, 10, null, Ct)).Should().BeEquivalentTo("a", "b");
    }

    [Fact]
    public async Task A_cancelled_batch_pop_between_the_two_instances_answers_the_members_it_took()
    {
        using var cancel = new CancellationTokenSource();
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        await kit.AddAsync(kit.Other, "a", "b");
        await kit.AddAsync(kit.Target, "c");
        kit.Pops.Before = call =>
        {
            if (call == 2)
            {
                cancel.Cancel();
            }
        };

        (await kit.Client.PopAsync<string>(Key, 10, null, cancel.Token)).Should().BeEquivalentTo("a", "b");

        (await kit.MembersAsync(kit.Target)).Should().Equal("c");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_add_under_an_identity_the_instances_left_is_planned_again(bool reverse)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.SetControlIdAsync("next");
        kit.Writes.Before = call =>
        {
            if (call == 1)
            {
                kit.Rig.Runtime.Current = kit.State with { Ep = kit.State.Ep + 1, Id = "next" };
            }
        };

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();

        (await kit.MembersAsync(kit.Target)).Should().Equal("x");
    }

    [Fact]
    public async Task An_add_under_a_control_record_that_never_matches_is_refused()
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        await kit.SetControlIdAsync("an-older-id");

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        (await kit.Db(RecordSide.Dst).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_add_on_a_fenced_target_counts_nothing_and_is_refused_after_three_attempts(bool reverse)
    {
        var target = reverse ? RecordSide.Src : RecordSide.Dst;
        var attempts = 0;
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, (side, db) => side != target ? db : InterceptingProxy.Wrap(db, (method, _) =>
        {
            if (method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                Interlocked.Increment(ref attempts);
            }

            return InterceptingProxy.Proceed;
        }));
        var control = kit.Rig.Kit.Placement.Names(kit.Target).ControlFor(kit.Rig.Kit.Group, kit.SetKey);
        await kit.Db(kit.Target).HashSetAsync(control, MoveScripts.ExitFenceEpochField, kit.State.Ep + 1);
        Volatile.Write(ref attempts, 0);

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        attempts.Should().Be(3);
        (await kit.Db(kit.Target).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
    }

    [Fact]
    public async Task A_group_with_no_adopted_state_is_closed_to_writes_and_reads()
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        kit.Rig.Runtime.Current = null;

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.CountAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
    }

    [Fact]
    public async Task Off_serves_the_application_set_cache()
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        kit.Rig.Runtime.Current = kit.State with { State = KeyMoveStates.Off };

        await kit.Client.AddAsync<string>(Key, "x", null, Ct);

        kit.Plain.Calls.Should().Equal("AddAsync");
    }
}
