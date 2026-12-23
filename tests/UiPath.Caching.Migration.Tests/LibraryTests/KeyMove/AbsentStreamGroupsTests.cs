using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class AbsentStreamGroupsTests
{
    private const string Gone = "urn:gone";
    private const string Last = "5-0";
    private const string Behind = "1-0";

    private static readonly TimeSpan Fresh = TimeSpan.FromMinutes(2);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Step = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan Past = Window + TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Recent = TimeSpan.FromSeconds(1);

    private readonly ManualTimeProvider _time = new(new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero));
    private long _term;

    [Fact]
    public async Task Consumers_that_are_all_idle_past_the_window_are_departed_at_once() =>
        (await JudgeAsync(Judge(), Listed(), Last, [Past, Past])).Should().Equal(Gone);

    [Fact]
    public async Task One_consumer_that_read_within_the_window_keeps_a_group_at_the_head() =>
        (await JudgeAsync(Judge(), Listed(), Last, [Past, Recent])).Should().BeEmpty();

    [Fact]
    public async Task A_group_with_no_consumer_at_the_head_is_never_judged()
    {
        var judge = Judge();
        (await OverAsync(Window * 3, () => JudgeAsync(judge, Listed(), Last, [], delivered: Last))).Should().BeEmpty();
    }

    [Fact]
    public async Task A_group_that_stands_behind_is_departed_only_after_the_whole_window()
    {
        var judge = Judge();

        (await OverAsync(Window - Step, () => JudgeAsync(judge, Listed(), Last, null))).Should().BeEmpty();
        _time.Advance(Step);

        (await JudgeAsync(judge, Listed(), Last, null)).Should().Equal(Gone);
    }

    [Fact]
    public async Task A_break_in_the_looks_longer_than_the_fresh_window_starts_the_wait_again()
    {
        var judge = Judge();
        await JudgeAsync(judge, Listed(), Last, null);
        _time.Advance(Window);

        (await JudgeAsync(judge, Listed(), Last, null)).Should().BeEmpty();
        (await OverAsync(Window - Step, () => JudgeAsync(judge, Listed(), Last, null))).Should().BeEmpty("the wait began at the look after the break");
    }

    [Fact]
    public async Task A_judged_group_carries_what_it_was_judged_on()
    {
        var judge = Judge();
        var idle = await judge.JudgeAsync("g", "s", "7:fwd", Listed(), Last, [(Gone, Behind, 0)], _ => Task.FromResult<IReadOnlyList<TimeSpan>?>([Past]));
        var standing = new List<StreamGroupEvidence>();
        for (var passed = TimeSpan.Zero; passed <= Window; passed += Step, _time.Advance(Step))
        {
            standing.AddRange(await judge.JudgeAsync("g", "t", "7:fwd", Listed(), Last, [(Gone, Behind, 0)], null));
        }

        idle.Should().Equal(new StreamGroupEvidence(Gone, Behind, Window));
        standing.Should().Equal(new StreamGroupEvidence(Gone, Behind));
    }

    [Fact]
    public async Task A_restarted_group_waits_the_whole_window_again()
    {
        var judge = Judge();
        await OverAsync(Window - Step, () => JudgeAsync(judge, Listed(), Last, null));
        _time.Advance(Step);

        judge.Restart("g", "s", Gone);

        (await JudgeAsync(judge, Listed(), Last, null)).Should().BeEmpty();
    }

    [Theory]
    [InlineData("position")]
    [InlineData("entry")]
    [InlineData("unreadable")]
    [InlineData("no fresh node")]
    [InlineData("leader")]
    [InlineData("move")]
    [InlineData("group ended")]
    [InlineData("move ended")]
    public async Task The_wait_starts_again_when(string change)
    {
        var judge = Judge();
        await OverAsync(Window - Step, () => JudgeAsync(judge, Listed(), Last, null));
        _time.Advance(Step);

        switch (change)
        {
            case "position":
                (await JudgeAsync(judge, Listed(), Last, null, delivered: "2-0")).Should().BeEmpty();
                break;
            case "entry":
                (await JudgeAsync(judge, Listed(Gone), Last, null)).Should().BeEmpty();
                break;
            case "unreadable":
                (await JudgeAsync(judge, null, Last, null)).Should().BeEmpty();
                break;
            case "no fresh node":
                (await JudgeAsync(judge, new DrainNodeList(null, null, Fresh, Window), Last, null)).Should().BeEmpty();
                break;
            case "leader":
                _term++;
                (await JudgeAsync(judge, Listed(), Last, null)).Should().BeEmpty();
                break;
            case "move":
                (await JudgeAsync(judge, Listed(), Last, null, move: "8:fwd")).Should().BeEmpty();
                break;
            case "group ended":
                await judge.JudgeAsync("g", "s", "7:fwd", Listed(), Last, [], null);
                break;
            default:
                judge.Forget("g");
                break;
        }

        (await JudgeAsync(judge, Listed(), Last, null, delivered: change == "position" ? "2-0" : Behind, move: change == "move" ? "8:fwd" : "7:fwd")).Should().BeEmpty();
    }

    [Fact]
    public async Task The_wait_is_kept_for_each_stream_on_its_own()
    {
        var judge = Judge();
        await OverAsync(Window - Step, () => JudgeAsync(judge, Listed(), Last, null));
        _time.Advance(Step);

        (await JudgeAsync(judge, Listed(), Last, null, stream: "other")).Should().BeEmpty();
        (await JudgeAsync(judge, Listed(), Last, null)).Should().Equal(Gone);
    }

    [Theory]
    [InlineData("5-0", "5-0")]
    [InlineData("6-0", "5-0")]
    [InlineData("5-10", "5-9")]
    [InlineData("0-0", "")]
    public async Task A_group_with_nothing_undelivered_is_not_judged_by_its_position(string delivered, string last)
    {
        var judge = Judge();
        (await OverAsync(Window * 2, () => JudgeAsync(judge, Listed(), last, null, delivered: delivered))).Should().BeEmpty();
    }

    [Fact]
    public async Task A_group_whose_name_has_an_entry_is_never_judged()
    {
        var judge = Judge();
        (await OverAsync(Window * 2, () => JudgeAsync(judge, Listed(Gone), Last, [Past]))).Should().BeEmpty();
    }

    [Theory]
    [InlineData("urn:gone", "lib=4;inst=a;vr=json", true)]
    [InlineData("urn:gone#router", "kind=router;inst=a;build=1;mig=", true)]
    [InlineData("urn:gone", "a later layout", true)]
    public void Every_field_of_the_node_hash_is_an_entry_of_its_node(string field, string text, bool listed)
    {
        var list = DrainNodeList.Of(null, [new NodeEntry("urn:other#router", "kind=router;inst=b;build=1;mig=", Recent), new NodeEntry(field, text, Window * 2)], Fresh, Window);

        list.Listed!.Contains(Gone).Should().Be(listed);
    }

    [Theory]
    [InlineData("lib=4;inst=a;vr=json", 1, true)]
    [InlineData("kind=router;inst=a;build=1;mig=", 1, true)]
    [InlineData("kind=router;inst=a;build=1;mig=;left=1", 1, false)]
    [InlineData("lib=4;inst=a;vr=json;left=1", 1, false)]
    [InlineData("kind=router;inst=a;build=1;mig=", 600, false)]
    public void Nothing_is_listed_while_no_node_is_fresh(string text, int seconds, bool listed) =>
        (DrainNodeList.Of(null, [new NodeEntry("urn:other", text, TimeSpan.FromSeconds(seconds))], Fresh, Window).Listed is not null).Should().Be(listed);

    private static DrainNodeList Listed(params string[] names) => new(null, names.ToHashSet(StringComparer.Ordinal), Fresh, Window);

    private static async Task<List<string>> JudgeAsync(AbsentStreamGroups judge, DrainNodeList? nodes, string last, TimeSpan[]? idle, string delivered = Behind, string move = "7:fwd", string stream = "s") =>
        [.. (await judge.JudgeAsync("g", stream, move, nodes, last, [(Gone, delivered, 0)], idle is null ? null : _ => Task.FromResult<IReadOnlyList<TimeSpan>?>(idle))).Select(group => group.Name)];

    private AbsentStreamGroups Judge() => new(_time, _ => _term);

    // Looks each step for the time, and returns what any look judged.
    private async Task<List<string>> OverAsync(TimeSpan time, Func<Task<List<string>>> look)
    {
        var judged = new List<string>(await look());
        for (var passed = Step; passed <= time; passed += Step)
        {
            _time.Advance(Step);
            judged.AddRange(await look());
        }

        return judged;
    }
}
