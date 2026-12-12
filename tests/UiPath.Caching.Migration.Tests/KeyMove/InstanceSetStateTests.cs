using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The set client of an instance move in each state: where an add goes, what a finished move leaves, what a refused instance does to a call, and which control records an add reads.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceSetStateTests(TwoServerFixture fixture)
{
    private const string Key = InstanceSetKit.Key;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Preparing, 0, MoverPasses.Forward, false, false)]
    [InlineData(KeyMoveStates.Switching, 0, MoverPasses.Forward, false, false)]
    [InlineData(KeyMoveStates.Copied, 1, MoverPasses.Forward, false, true)]
    [InlineData(KeyMoveStates.Done, 1, MoverPasses.Forward, false, true)]
    [InlineData(KeyMoveStates.Done, 1, MoverPasses.Forward, true, true)]
    [InlineData(KeyMoveStates.Preparing, 1, MoverPasses.Reverse, false, true)]
    [InlineData(KeyMoveStates.Copied, 1, MoverPasses.Reverse, false, false)]
    public async Task An_add_goes_to_the_target_instance_of_each_state(string stage, int nPop, string direction, bool swept, bool toDestination)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, direction == MoverPasses.Reverse);
        await kit.UseStateAsync(stage, nPop, direction, swept);
        var (target, other) = toDestination ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();
        (await kit.Client.AddAsync<string>(Key, ["y", "x"], null, Ct)).Should().Be(1);

        (await kit.MembersAsync(target)).Should().Equal("x", "y");
        (await kit.Db(other).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
    }

    [Theory]
    [InlineData(false, "add")]
    [InlineData(false, "remove")]
    [InlineData(false, "delete")]
    [InlineData(true, "add")]
    [InlineData(true, "remove")]
    [InlineData(true, "delete")]
    public async Task A_source_that_fails_a_write_counts_toward_the_breaker(bool reverse, string write)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (_, _) => throw DatabaseHooks.Down());

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, Wrap, breaker);
        async Task Call()
        {
            switch (write)
            {
                case "add":
                    await kit.Client.AddAsync<string>(Key, "x", null, Ct);
                    break;
                case "remove":
                    await kit.Client.RemoveItemAsync(Key, "x", Ct);
                    break;
                default:
                    await kit.Client.RemoveAsync<string>(Key, Ct);
                    break;
            }
        }

        await Task.WhenAny(Call());

        breaker.State.Should().NotBe(SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_add_before_the_first_pop_asks_the_destination_each_time_until_the_control_records_are_sampled_to_agree(bool agrees)
    {
        var toDestination = 0;
        IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Dst ? db : Support.InterceptingProxy.Wrap(db, (_, _) =>
        {
            toDestination++;
            return Support.InterceptingProxy.Proceed;
        });

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false, Wrap);
        await kit.UseStateAsync(KeyMoveStates.Preparing, 0);
        kit.Rig.Runtime.Agrees = agrees;
        await kit.Client.AddAsync<string>(Key, "a", null, Ct);
        toDestination = 0;

        await kit.Client.AddAsync<string>(Key, "b", null, Ct);

        (toDestination > 0).Should().Be(!agrees);
        (await kit.MembersAsync(RecordSide.Src)).Should().Equal("a", "b");
    }

    [Fact]
    public async Task A_source_the_breaker_refuses_is_not_sent_a_command_while_it_is_the_target()
    {
        var sent = 0;
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (_, _) =>
        {
            sent++;
            return Support.InterceptingProxy.Proceed;
        });

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: true, Wrap, breaker);
        await kit.AddAsync(kit.Other, "a");
        breaker.Failed();
        sent = 0;

        await FluentActions.Awaiting(() => kit.Client.CountAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.MembersAsync<string>(Key, null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Should().BeEquivalentTo("a");
        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "e", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.RemoveAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.PopAsync<string>(Key, null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>("an empty answer cannot be given for a set the source may still hold");
        sent.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Members_left_on_the_source_when_the_move_is_done_are_still_read_popped_and_checked(bool swept)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        await kit.AddAsync(RecordSide.Src, "a", "b");
        await kit.AddAsync(RecordSide.Dst, "c");
        await kit.UseStateAsync(KeyMoveStates.Done, 1, MoverPasses.Forward, swept);

        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(3);
        (await kit.Client.MembersAsync<string>(Key, null, Ct)).Should().BeEquivalentTo("a", "b", "c");
        (await kit.Client.AddAsync<string>(Key, "a", null, Ct)).Should().BeFalse("the source still holds it");
        (await kit.Client.PopAsync<string>(Key, 2, null, Ct)).Should().BeEquivalentTo("a", "b");
        (await kit.MembersAsync(RecordSide.Dst)).Should().Equal("c");
    }

    [Theory]
    [InlineData(false, false, "count")]
    [InlineData(false, false, "members")]
    [InlineData(false, false, "contains")]
    [InlineData(false, false, "item")]
    [InlineData(false, true, "count")]
    [InlineData(false, true, "members")]
    [InlineData(false, true, "contains")]
    [InlineData(false, true, "item")]
    [InlineData(true, false, "count")]
    [InlineData(true, false, "members")]
    [InlineData(true, false, "contains")]
    [InlineData(true, false, "item")]
    [InlineData(true, true, "count")]
    [InlineData(true, true, "members")]
    [InlineData(true, true, "contains")]
    [InlineData(true, true, "item")]
    public async Task A_read_that_fails_on_either_instance_fails_the_call_as_the_string_client_answers_unavailable(bool reverse, bool breakSource, string read)
    {
        var failing = false;
        var broken = breakSource ? RecordSide.Src : RecordSide.Dst;
        IDatabase Wrap(RecordSide side, IDatabase db) => Support.InterceptingProxy.Wrap(db, (_, _) =>
        {
            if (failing && side == broken)
            {
                throw DatabaseHooks.Down();
            }

            return Support.InterceptingProxy.Proceed;
        });

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, Wrap);
        await kit.AddAsync(kit.Other, "a");
        failing = true;
        async Task Call()
        {
            switch (read)
            {
                case "count":
                    await kit.Client.CountAsync<string>(Key, Ct);
                    break;
                case "members":
                    await kit.Client.MembersAsync<string>(Key, null, Ct);
                    break;
                case "item":
                    await kit.Client.ContainsItemAsync(Key, "a", Ct);
                    break;
                default:
                    await kit.Client.ContainsAsync<string>(Key, Ct);
                    break;
            }
        }

        await FluentActions.Awaiting(Call).Should().ThrowAsync<CacheUnavailableException>();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_read_the_pipeline_abandons_is_unanswered_like_a_failed_one(bool reverse, bool breakSource)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        var broken = breakSource ? RecordSide.Src : RecordSide.Dst;
        IDatabase Wrap(RecordSide side, IDatabase db) => side != broken ? db : Support.InterceptingProxy.Wrap(db, (method, _) =>
            method.Name == nameof(IDatabase.SetLengthAsync) ? throw new AbandonedException() : Support.InterceptingProxy.Proceed);

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, Wrap, breaker);

        await FluentActions.Awaiting(() => kit.Client.CountAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        (breaker.State != SourceBreakerState.Closed).Should().Be(breakSource, "only the source's failures count toward its breaker");
    }

    [Fact]
    public async Task A_write_the_pipeline_abandons_on_the_source_counts_toward_the_breaker()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        static IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (_, _) => throw new AbandonedException());

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: true, Wrap, breaker);
        await Task.WhenAny(kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask());

        breaker.State.Should().NotBe(SourceBreakerState.Closed);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failed_batch_counts_one_failure_of_the_source_and_not_one_per_member(bool reverse)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 2 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        static IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (_, _) => throw DatabaseHooks.Down());
        string[] members = ["a", "b", "c", "d", "e"];

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse, Wrap, breaker);
        await Task.WhenAny(kit.Client.AddAsync<string>(Key, members, null, Ct).AsTask());
        var afterOne = breaker.State;
        await Task.WhenAny(kit.Client.AddAsync<string>(Key, members, null, Ct).AsTask());

        afterOne.Should().Be(SourceBreakerState.Closed);
        breaker.State.Should().NotBe(SourceBreakerState.Closed);
    }

    [Fact]
    public async Task A_source_that_the_breaker_refuses_fails_reads_and_writes_that_need_it_and_pops_from_the_destination()
    {
        var sent = 0;
        var refusing = false;
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (method, _) =>
        {
            sent++;
            return refusing && method.Name == nameof(IDatabase.SetPopAsync) ? throw DatabaseHooks.Down() : Support.InterceptingProxy.Proceed;
        });

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false, Wrap, breaker);
        await kit.AddAsync(kit.Other, "a");
        await kit.AddAsync(kit.Target, "c", "d");

        refusing = true;
        (await kit.Client.PopAsync<string>(Key, 10, null, Ct)).Should().BeEquivalentTo("c", "d");
        breaker.State.Should().NotBe(SourceBreakerState.Closed);
        sent = 0;

        await FluentActions.Awaiting(() => kit.Client.CountAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.ContainsAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.ContainsItemAsync(Key, "a", Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.MembersAsync<string>(Key, null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "e", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.RemoveItemAsync(Key, "a", Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.RemoveAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await kit.AddAsync(kit.Target, "f");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().Be("f");
        sent.Should().Be(0, "no command waits on the refused source");
    }

    [Fact]
    public async Task A_source_that_fails_a_read_fails_the_call_and_counts_toward_the_breaker()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        static IDatabase Wrap(RecordSide side, IDatabase db) => side != RecordSide.Src ? db : Support.InterceptingProxy.Wrap(db, (method, _) =>
            method.Name == nameof(IDatabase.SetLengthAsync) ? throw DatabaseHooks.Down() : Support.InterceptingProxy.Proceed);

        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false, Wrap, breaker);

        await FluentActions.Awaiting(() => kit.Client.CountAsync<string>(Key, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        breaker.State.Should().NotBe(SourceBreakerState.Closed);
    }

    [Fact]
    public async Task Before_the_first_pop_an_add_checks_the_control_record_of_both_instances()
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse: false);
        await kit.UseStateAsync(KeyMoveStates.Preparing, 0);
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeNull("an empty pop would stand for an absent other side");
        await kit.Db(RecordSide.Dst).HashSetAsync(kit.Rig.Kit.Placement.Names(RecordSide.Dst).ControlFor(kit.Rig.Kit.Group, kit.SetKey), [new(StateFields.RecordNPop, 1), new(StateFields.State, KeyMoveStates.Copying)]);

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        (await kit.Db(RecordSide.Src).KeyExistsAsync(kit.SetKey)).Should().BeFalse("the destination's record is ahead of the source's, so nothing is written under the older one");
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public async Task An_add_reads_the_control_record_of_each_instance_it_touches(bool reverse, bool breakSource)
    {
        await using var kit = await InstanceSetKit.OpenAsync(fixture, reverse);
        await kit.SetControlIdAsync(breakSource ? RecordSide.Src : RecordSide.Dst, "another-id");

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();

        (await kit.Db(kit.Target).KeyExistsAsync(kit.SetKey)).Should().BeFalse();
    }

    // What the read pipeline throws when it gives up a call: neither a Redis nor a timeout exception.
    public sealed class AbandonedException : Exception;
}
