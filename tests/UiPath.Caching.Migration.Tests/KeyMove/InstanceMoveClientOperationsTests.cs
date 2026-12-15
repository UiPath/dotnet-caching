using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveClientOperationsTests(TwoServerFixture fixture)
{
    private const string First = "v1";
    private const string Second = "v2";
    private const string Junk = "junk:bytes";

    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);

    public static TheoryData<string, bool> OneCopyStages => new()
    {
        { KeyMoveStates.Off, true },
        { KeyMoveStates.Done, false },
        { InstanceMoveRig.DoneSwept, false },
    };

    public static TheoryData<string, bool> MovingStages => new()
    {
        { KeyMoveStates.Preparing, false },
        { KeyMoveStates.Switching, false },
        { KeyMoveStates.Copying, false },
        { KeyMoveStates.Copied, false },
        { KeyMoveStates.Preparing, true },
        { KeyMoveStates.Copying, true },
        { KeyMoveStates.Copied, true },
        { KeyMoveStates.Done, true },
    };

    public static TheoryData<string> ConditionalForms => [.. Forms.Keys];

    public static TheoryData<string, string> ConditionalFormsInDone
    {
        get
        {
            var data = new TheoryData<string, string>();
            foreach (var form in Forms.Keys)
            {
                data.Add(form, KeyMoveStates.Done);
                data.Add(form, InstanceMoveRig.DoneSwept);
            }

            return data;
        }
    }

    private static Dictionary<string, Func<InstanceMoveClient<Item>, Task<bool>>> Forms { get; } = new()
    {
        ["create"] = async client => (await client.TryCreateAsync("k", new Item(Second), null, Ct)).Outcome != AddOutcome.NotSent,
        ["add"] = async client => (await client.TryAddAsync("k", new Item(Second), null, Ct)).Kind != TryAddKind.Failed,
        ["fill"] = async client => (await client.FillAsync("k", new Item(Second), null, null, Ct)).Outcome != WriteOutcome.NotSent,
        ["library fill"] = async client => (await client.TryFillAsync("k", new Item(Second), null, Ct)).Outcome != FillOutcome.Failed,
        ["swap"] = async client => (await client.SetIfChangedAsync("k", new Item(Second), EqualityComparer<Item>.Default, null, Ct)).Write.Outcome != WriteOutcome.NotSent,
        ["refresh"] = async client => (await client.RefreshAsync("k", CacheExpiry.After(Life), Ct)).Outcome != WriteOutcome.NotSent,
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_create_writes_only_an_absent_key_on_the_side_that_holds_the_cache(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.Client;
        var deadline = rig.Kit.Time.GetUtcNow() + Life;

        (await client.TryCreateAsync("k", new Item(First), deadline, Ct)).Outcome.Should().Be(AddOutcome.Added);
        (await client.TryCreateAsync("k", new Item(Second), null, Ct)).Outcome.Should().Be(AddOutcome.Exists);
        var added = await client.TryAddAsync("a", new Item(First), null, Ct);
        var existing = await client.TryAddAsync("k", new Item(Second), null, Ct);

        added.Kind.Should().Be(TryAddKind.Created);
        existing.Kind.Should().Be(TryAddKind.Exists);
        (await rig.Raw(side).StringGetAsync(rig.Data(side, "k"))).Should().Be((RedisValue)First);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, "k")))!.Value.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
        (await rig.Raw(Other(side)).KeyExistsAsync(rig.Data(Other(side), "k"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_swap_fills_an_absent_key_replaces_a_different_value_and_leaves_an_equal_one(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var comparer = EqualityComparer<Item>.Default;

        var filled = await rig.Client.SetIfChangedAsync("k", new Item(First), comparer, null, Ct);
        var unchanged = await rig.Client.SetIfChangedAsync("k", new Item(First), comparer, null, Ct);
        var replaced = await rig.Client.SetIfChangedAsync("k", new Item(Second), comparer, null, Ct);

        (filled.Change.Outcome, filled.Write.Outcome).Should().Be((ChangeOutcome.Filled, WriteOutcome.Committed));
        (unchanged.Change.Outcome, unchanged.Write.Outcome, unchanged.Change.Current).Should().Be((ChangeOutcome.Unchanged, WriteOutcome.NotSent, new Item(First)));
        (replaced.Change.Outcome, replaced.Write.Outcome, replaced.Change.Current).Should().Be((ChangeOutcome.Replaced, WriteOutcome.Committed, new Item(Second)));
        (await rig.Raw(side).StringGetAsync(rig.Data(side, "k"))).Should().Be((RedisValue)Second);
        (await rig.Raw(Other(side)).KeyExistsAsync(rig.Data(Other(side), "k"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_fill_never_writes_over_a_value_and_leaves_the_winner_for_the_router(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var data = rig.Data(side, "k");
        await rig.Raw(side).StringSetAsync(data, First, Life);
        var lost = new FillBox<Item>();
        var unreadable = new FillBox<Item>();

        var fill = await rig.Client.FillAsync("k", new Item(Second), null, lost, Ct);
        await rig.Raw(side).StringSetAsync(rig.Data(side, "j"), Junk);
        var junk = await rig.Client.FillAsync("j", new Item(Second), null, unreadable, Ct);

        fill.Outcome.Should().Be(WriteOutcome.NotSent);
        (lost.Lost, lost.Stored).Should().Be((true, new Item(First)));
        lost.StoredExpiration.Should().BeAfter(rig.Kit.Time.GetUtcNow()).And.BeOnOrBefore(rig.Kit.Time.GetUtcNow() + Life);
        (await rig.Raw(side).StringGetAsync(data)).Should().Be((RedisValue)First);
        junk.Outcome.Should().Be(WriteOutcome.NotSent);
        (unreadable.Lost, unreadable.Unreadable).Should().Be((true, true));
        (await rig.Raw(side).StringGetAsync(rig.Data(side, "j"))).Should().Be((RedisValue)Junk);
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_fill_whose_deadline_passed_neither_writes_nor_deletes(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var data = rig.Data(side, "k");
        await rig.Raw(side).StringSetAsync(data, First);
        var deadline = rig.Kit.Time.GetUtcNow().AddSeconds(5);
        rig.Kit.Time.Advance(TimeSpan.FromSeconds(6));

        var over = await rig.Client.FillAsync("k", new Item(Second), deadline, null, Ct);
        var absent = await rig.Client.FillAsync("never", new Item(Second), deadline, null, Ct);

        (over.Outcome, absent.Outcome).Should().Be((WriteOutcome.NotSent, WriteOutcome.NotSent));
        (await rig.Raw(side).StringGetAsync(data)).Should().Be((RedisValue)First);
        (await rig.Raw(side).KeyExistsAsync(rig.Data(side, "never"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task The_library_fill_adds_an_absent_key_and_reports_the_value_that_won(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var deadline = rig.Kit.Time.GetUtcNow() + Life;

        var added = await rig.Client.TryFillAsync("k", new Item(First), deadline, Ct);
        var existed = await rig.Client.TryFillAsync("k", new Item(Second), null, Ct);
        var nothing = await rig.Client.TryFillAsync("k", null, null, Ct);

        added.Should().Be(new FillResult<Item>(FillOutcome.Added, null, deadline));
        (existed.Outcome, existed.Existing).Should().Be((FillOutcome.Existed, new Item(First)));
        existed.Expiration.Should().BeAfter(rig.Kit.Time.GetUtcNow()).And.BeOnOrBefore(deadline);
        nothing.Outcome.Should().Be(FillOutcome.Failed);
        (await rig.Raw(side).StringGetAsync(rig.Data(side, "k"))).Should().Be((RedisValue)First);
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_refresh_sets_the_life_of_a_present_key_and_the_life_reads_report_it(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.Client;
        var deadline = rig.Kit.Time.GetUtcNow() + Life;
        await client.TryCreateAsync("k", new Item(First), deadline, Ct);

        var left = await client.TimeToLiveAsync("k", Ct);
        var expires = await client.ExpireTimeAsync("k", Ct);
        var refreshed = await client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct);
        var longer = await client.TimeToLiveAsync("k", Ct);
        var absent = await client.RefreshAsync("never", CacheExpiry.After(Life), Ct);
        var unchanged = await client.RefreshAsync("k", CacheExpiry.Default, Ct);

        left.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
        expires.Should().BeAfter(rig.Kit.Time.GetUtcNow()).And.BeOnOrBefore(deadline);
        refreshed.Outcome.Should().Be(WriteOutcome.Committed);
        longer.Should().BeGreaterThan(Life).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
        (absent.Outcome, unchanged.Outcome).Should().Be((WriteOutcome.NotSent, WriteOutcome.NotSent));
        (await client.TimeToLiveAsync("never", Ct)).Should().BeNull();
        (await rig.Raw(side).KeyExistsAsync(rig.Data(side, "never"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(MovingStages))]
    public async Task While_the_move_runs_every_conditional_form_is_refused_without_an_exception_and_nothing_is_written(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = rig.Client;
        var item = new Item(First);
        (await client.SetAsync("held", item, null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        var create = await client.TryCreateAsync("k", item, null, Ct);
        var add = await client.TryAddAsync("k", item, null, Ct);
        var swap = await client.SetIfChangedAsync("k", item, EqualityComparer<Item>.Default, null, Ct);
        var fill = await client.TryFillAsync("k", item, null, Ct);
        var refresh = await client.RefreshAsync("held", CacheExpiry.After(Life), Ct);

        create.Outcome.Should().Be(AddOutcome.NotSent);
        (add.Kind, add.Failure.Outcome).Should().Be((TryAddKind.Failed, WriteOutcome.NotSent));
        swap.Write.Outcome.Should().Be(WriteOutcome.NotSent);
        fill.Outcome.Should().Be(FillOutcome.Failed);
        refresh.Outcome.Should().Be(WriteOutcome.NotSent);
        (await client.TimeToLiveAsync("held", Ct)).Should().BeNull();
        (await client.ExpireTimeAsync("held", Ct)).Should().BeNull();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            (await rig.Raw(side).KeyExistsAsync(rig.Data(side, "k"))).Should().BeFalse();
        }
    }

    [Theory]
    [MemberData(nameof(ConditionalForms))]
    public async Task A_conditional_write_before_the_sweep_deletes_the_copied_source_value_first_so_no_older_value_stays_live(string form)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Done);
        await SeedCopiedAsync(rig, form);
        var src = rig.Data(RecordSide.Src, "k");

        var reached = await Forms[form](rig.Client);

        reached.Should().BeTrue("the form reached the destination");
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(src)).Should().BeFalse("no forward effect leaves a live value on the source");
        await rig.Raw(RecordSide.Dst).KeyDeleteAsync(rig.Data(RecordSide.Dst, "k"));
        rig.Runtime.Current = state with { Direction = MoverPasses.Reverse, State = KeyMoveStates.Copying };
        (await rig.Client.ReadAsync("k", Ct)).Kind.Should().NotBe(ReadOutcome.Found, "the older source value is gone, so a reverse read cannot return it");
    }

    [Theory]
    [MemberData(nameof(ConditionalForms))]
    public async Task A_conditional_write_after_the_sweep_does_not_touch_the_source(string form)
    {
        var sent = 0;
        var options = new InstanceMoveRig.RigOptions { EffectsOnSrc = database => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent)) };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        await rig.UseAsync(InstanceMoveRig.DoneSwept);
        await SeedCopiedAsync(rig, form);

        (await Forms[form](rig.Client)).Should().BeTrue();

        Volatile.Read(ref sent).Should().Be(0);
    }

    [Theory]
    [MemberData(nameof(ConditionalForms))]
    public async Task A_conditional_write_before_the_sweep_is_not_sent_while_the_source_breaker_is_open(string form)
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1 }, new ManualTimeProvider(DateTimeOffset.UnixEpoch), _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Done);
        await SeedCopiedAsync(rig, form);
        breaker.Failed();

        (await Forms[form](rig.Client)).Should().BeFalse();

        (await rig.Raw(RecordSide.Dst).StringGetAsync(rig.Data(RecordSide.Dst, "k"))).Should().NotBe((RedisValue)Second);
    }

    [Theory]
    [MemberData(nameof(ConditionalFormsInDone))]
    public async Task A_conditional_write_in_a_done_state_that_is_not_durable_is_not_sent_to_either_side(string form, string stage)
    {
        var sent = 0;
        var options = new InstanceMoveRig.RigOptions
        {
            EffectsOnSrc = database => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent)),
            EffectsOnDst = database => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent)),
        };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: options);
        var state = await rig.UseAsync(stage);
        await SeedCopiedAsync(rig, form);
        rig.Runtime.Current = state with { Durable = false };

        (await Forms[form](rig.Client)).Should().BeFalse();

        Volatile.Read(ref sent).Should().Be(0);
        (await rig.Raw(RecordSide.Src).StringGetAsync(rig.Data(RecordSide.Src, "k"))).Should().Be((RedisValue)First);
    }

    [Theory]
    [MemberData(nameof(ConditionalForms))]
    public async Task A_conditional_write_that_times_out_keeps_its_unit_counted_until_the_settle_window_has_passed(string form)
    {
        static IDatabase Lost(IDatabase database) => DatabaseHooks.Failing(database, () => new TimeoutException("The reply was lost."));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { EffectsOnSrc = Lost });
        var state = await rig.UseAsync(KeyMoveStates.Off);
        var gate = rig.Runtime.Gate;

        await Forms[form](rig.Client);
        gate.Switch(rig.Kit.Group, state.Ep + 1, "next");

        gate.OlderUnits(rig.Kit.Group).Should().Be(1, "the command may still land, so the next identity waits for it");
        rig.Kit.Time.Advance(InstanceMoveRig.Settle - TimeSpan.FromSeconds(1));
        gate.OlderUnits(rig.Kit.Group).Should().Be(1);
        rig.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        gate.OlderUnits(rig.Kit.Group).Should().Be(0);
    }

    [Theory]
    [InlineData(KeyMoveStates.Done, WriteOutcome.Unknown)]
    [InlineData(InstanceMoveRig.DoneSwept, WriteOutcome.NotSent)]
    public async Task A_destination_write_that_never_left_is_unknown_once_the_source_copy_was_deleted(string stage, WriteOutcome expected)
    {
        static IDatabase Queued(IDatabase database) => DatabaseHooks.Failing(database, () => new RedisTimeoutException(CommandFlags.None, "The command was never sent.", CommandStatus.WaitingToBeSent));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { EffectsOnDst = Queued });
        await rig.UseAsync(stage);

        var result = await rig.Client.RefreshAsync("k", CacheExpiry.After(Life), Ct);

        result.Outcome.Should().Be(expected);
    }

    private static async Task SeedCopiedAsync(InstanceMoveRig rig, string form)
    {
        await rig.Raw(RecordSide.Src).StringSetAsync(rig.Data(RecordSide.Src, "k"), First);
        if (form is "swap" or "refresh")
        {
            await rig.Raw(RecordSide.Dst).StringSetAsync(rig.Data(RecordSide.Dst, "k"), First);
        }
    }

    private static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;
}
