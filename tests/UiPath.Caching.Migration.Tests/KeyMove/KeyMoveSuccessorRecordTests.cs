using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Writes of a process that still runs a finished key move, after the first enable of the instance move deleted the control records of that move or wrote its own there.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveSuccessorRecordTests(RedisFixture fixture)
{
    private const string Successor = "im1";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);

    private static readonly TimeSpan Poll = new KeyMoveOptions().AdmissionPoll;

    /// <summary>The stage in the record, the stage it had before, and whether the write goes on. An abandon of the key move leaves it off after done, and a new instance move leaves it off after off.</summary>
    public static TheoryData<string, string, bool> Records => new()
    {
        { KeyMoveStates.Off, KeyMoveStates.Off, true },
        { KeyMoveStates.Off, KeyMoveStates.Done, false },
        { KeyMoveStates.Preparing, KeyMoveStates.Off, false },
        { KeyMoveStates.Done, KeyMoveStates.Copied, false },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Records))]
    public async Task A_hash_write_goes_on_only_under_an_instance_move_that_has_not_started(string stage, string previous, bool written)
    {
        await using var kit = await SweptAsync();
        await RecordAsync(kit.Kit, stage, previous);

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "new")), Replace, Ct);

        result.Outcome.Should().Be(written ? WriteOutcome.Committed : WriteOutcome.NotSent);
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", written ? "new" : "old");
        (await kit.Db.KeyExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(Records))]
    public async Task A_conditional_hash_write_goes_on_only_under_an_instance_move_that_has_not_started(string stage, string previous, bool written)
    {
        await using var kit = await SweptAsync();
        await RecordAsync(kit.Kit, stage, previous);

        var result = await kit.Client.SetFieldsIfAsync("k", "F", new Item("old"), KeyMoveHashKit.Items(("F", "new")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

        result.Outcome.Should().Be(written ? WriteOutcome.Committed : WriteOutcome.NotSent);
        result.ConditionNotMet.Should().BeFalse("the guard was not judged");
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", written ? "new" : "old");
    }

    [Theory]
    [MemberData(nameof(Records))]
    public async Task A_refresh_of_a_hash_goes_on_only_under_an_instance_move_that_has_not_started(string stage, string previous, bool written)
    {
        await using var kit = await SweptAsync();
        var life = CacheExpiry.After(TimeSpan.FromHours(2));
        var metadata = new Dictionary<string, string?> { ["owner"] = "you" };
        await RecordAsync(kit.Kit, stage, previous);

        var expected = written ? WriteOutcome.Committed : WriteOutcome.NotSent;
        (await kit.Client.RefreshAsync("k", life, metadata, Ct)).Outcome.Should().Be(expected);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).HasValue.Should().Be(written);
        (await kit.Db.HashExistsAsync(kit.N("k"), KnownFieldNames.MetadataKey)).Should().Be(written);
        (await kit.Client.RefreshAsync("k", life, Ct)).Outcome.Should().Be(expected);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).HasValue.Should().Be(written);
    }

    [Fact]
    public async Task A_conditional_hash_write_cancelled_while_it_reads_the_record_sends_nothing_more()
    {
        using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await using var kit = await SweptAsync(interceptDb: db => InterceptingProxy.Wrap(db, (method, args) =>
        {
            if (method.Name == nameof(IDatabase.HashGetAsync) && args is [_, RedisValue[] fields, ..] && fields.Contains(StateFields.State))
            {
                cancelled.Cancel();
            }

            return InterceptingProxy.Proceed;
        }));
        await RecordAsync(kit.Kit, KeyMoveStates.Off);

        var result = await kit.Client.SetFieldsIfAsync("k", "F", new Item("old"), KeyMoveHashKit.Items(("F", "new")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), cancelled.Token);

        cancelled.IsCancellationRequested.Should().BeTrue();
        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "old");
    }

    [Fact]
    public async Task A_hash_write_between_the_delete_of_the_record_and_the_next_one_waits_for_it()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await SweptAsync(clock);
        await kit.Db.KeyDeleteAsync(Control(kit.Kit));

        var write = kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "new")), Replace, Ct).AsTask();
        await PassAsync(clock, write, TimeSpan.FromSeconds(1));
        write.IsCompleted.Should().BeFalse();
        await RecordAsync(kit.Kit, KeyMoveStates.Off);
        await PassAsync(clock, write, TimeSpan.FromSeconds(1));

        (await write.WaitAsync(TimeSpan.FromSeconds(10), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "new");
    }

    [Fact]
    public async Task A_hash_write_without_any_record_is_not_sent_after_a_short_wait()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await SweptAsync(clock);
        await kit.Db.KeyDeleteAsync(Control(kit.Kit));

        var write = kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "new")), Replace, Ct).AsTask();
        await PassAsync(clock, write, TimeSpan.FromSeconds(3));

        (await write.WaitAsync(TimeSpan.FromSeconds(10), Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "old");
    }

    [Theory]
    [InlineData(null, "", true)]
    [InlineData(KeyMoveStates.Off, KeyMoveStates.Off, true)]
    [InlineData(KeyMoveStates.Off, KeyMoveStates.Done, false)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Off, false)]
    public async Task A_string_write_that_learns_of_the_sweep_from_its_refusal_goes_on_only_when_no_move_has_started(string? stage, string previous, bool written)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Done);
        (await kit.Client.SetAsync("k", new Item("old"), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var before = await kit.GetAsync(kit.N("k"));
        kit.Plane.CatchingUp = () =>
        {
            kit.Plane.Rules = kit.Plane.Rules with { Acting = kit.Plane.Rules.Acting! with { Swept = true } };
            return Task.CompletedTask;
        };
        await kit.Db.KeyDeleteAsync(Control(kit));
        if (stage is not null)
        {
            await RecordAsync(kit, stage, previous);
        }

        var result = await kit.Client.SetAsync("k", new Item("new"), null, Ct);

        result.Outcome.Should().Be(written ? WriteOutcome.Committed : WriteOutcome.NotSent);
        var stored = await kit.GetAsync(kit.N("k"));
        (stored == before).Should().Be(!written);
    }

    private static RedisKey Control(KeyMoveKit kit) => kit.Names.ControlFor(kit.Group, kit.N("k"));

    private static Task RecordAsync(KeyMoveKit kit, string stage, string previous = KeyMoveStates.Off) =>
        kit.Db.HashSetAsync(Control(kit), [new HashEntry(StateFields.Id, Successor), new HashEntry(StateFields.State, stage), new HashEntry(StateFields.RecordPreviousState, previous)]);

    // Moves the clock one poll at a time, each once the write waits for it.
    private static async Task PassAsync(ManualTimeProvider clock, Task write, TimeSpan time)
    {
        for (var passed = TimeSpan.Zero; passed < time && !write.IsCompleted; passed += Poll)
        {
            await Task.WhenAny(write, clock.WhenTimerAsync(() => clock.HasTimerDueIn(Poll)));
            clock.Advance(Poll);
        }
    }

    private async Task<KeyMoveHashKit> SweptAsync(TimeProvider? clock = null, Func<IDatabase, IDatabase>? interceptDb = null)
    {
        var kit = await KeyMoveHashKit.CreateAsync(fixture, clock: clock, interceptDb: interceptDb);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(KeyMoveStates.Done, swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["F"] = "old" });
        return kit;
    }
}
