using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.FeatureFlags;

public sealed class PolledGroupsTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 12, 2, 0, 0, 0, TimeSpan.Zero));
    private readonly Dictionary<string, bool> _values = new() { ["a"] = true, ["b"] = false };
    private readonly HashSet<string> _failing = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Before_the_first_read_every_group_is_unread_and_so_is_a_group_that_was_not_named()
    {
        await using var sut = New();

        sut.Get("a").Read.Should().BeFalse();
        sut.Get("a").Failed.Should().BeFalse();
        sut.Get("never named").Read.Should().BeFalse();
    }

    [Fact]
    public async Task A_refresh_reads_every_group_and_announces_each_group_that_changed_once()
    {
        var changed = new List<string>();
        await using var sut = New();
        sut.Changed += changed.Add;

        await sut.RefreshAsync(Ct);
        await sut.RefreshAsync(Ct);
        _values["b"] = true;
        await sut.RefreshAsync(Ct);

        sut.Get("a").Value.Should().BeTrue();
        sut.Get("b").Value.Should().BeTrue();
        changed.Should().Equal("a", "b", "b");
    }

    [Fact]
    public async Task A_read_that_throws_keeps_the_value_of_that_group_and_marks_only_that_group_failed()
    {
        var changed = new List<string>();
        await using var sut = New();
        sut.Changed += changed.Add;
        await sut.RefreshAsync(Ct);

        _failing.Add("a");
        await sut.RefreshAsync(Ct);
        await sut.RefreshAsync(Ct);

        sut.Get("a").Failed.Should().BeTrue();
        sut.Get("a").Failure.Should().BeOfType<InvalidOperationException>();
        sut.Get("a").Value.Should().BeTrue("the last successful read stands");
        sut.Get("a").Read.Should().BeTrue();
        sut.Get("b").Failed.Should().BeFalse();
        changed.Should().Equal("a", "b", "a");
        _failing.Clear();
        _values["a"] = false;
        await sut.RefreshAsync(Ct);
        sut.Get("a").Failed.Should().BeFalse();
        sut.Get("a").Value.Should().BeFalse();
        changed.Should().Equal("a", "b", "a", "a");
    }

    [Fact]
    public async Task A_first_read_that_throws_leaves_the_group_unread_and_failed()
    {
        _failing.Add("a");
        await using var sut = New();

        await sut.RefreshAsync(Ct);

        sut.Get("a").Read.Should().BeFalse();
        sut.Get("a").Failed.Should().BeTrue();
        sut.Get("b").Read.Should().BeTrue();
    }

    [Fact]
    public async Task A_read_cancelled_by_the_given_token_is_not_a_failure()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await using var sut = new PolledGroups<bool>(["a"], (_, token) => ValueTask.FromCanceled<bool>(token), Interval, _clock);

        var refresh = async () => await sut.RefreshAsync(cancelled.Token);

        await refresh.Should().ThrowAsync<OperationCanceledException>();
        sut.Get("a").Failed.Should().BeFalse();
    }

    [Fact]
    public async Task A_handler_that_throws_does_not_stop_the_other_groups_from_being_read()
    {
        await using var sut = New();
        sut.Changed += group => throw new InvalidOperationException(group);

        await sut.RefreshAsync(Ct);

        sut.Get("a").Read.Should().BeTrue();
        sut.Get("b").Read.Should().BeTrue();
    }

    [Fact]
    public async Task The_started_poller_reads_at_once_and_follows_the_source_one_interval_later()
    {
        var signal = new TestSignal();
        await using var sut = New();
        sut.Changed += _ => signal.Pulse();

        sut.Start(Ct);
        await sut.FirstRefresh.WaitAsync(Ct);
        _values["b"] = true;
        sut.Get("b").Value.Should().BeFalse("the source changed but no poll has run");
        _clock.Advance(Interval - TimeSpan.FromSeconds(1));
        sut.Get("b").Value.Should().BeFalse("the interval has not passed");
        _clock.Advance(TimeSpan.FromSeconds(1));

        await signal.UntilAsync(() => sut.Get("b").Value, Ct);
    }

    [Fact]
    public async Task Disposing_stops_the_polling_and_a_poller_that_never_started_disposes_too()
    {
        var started = New();
        started.Start(Ct);
        await started.FirstRefresh.WaitAsync(Ct);
        await started.DisposeAsync();
        _values["b"] = true;
        _clock.Advance(Interval.Multiply(3));

        started.Get("b").Value.Should().BeFalse();
        var idle = New();
        await idle.DisposeAsync();
        idle.FirstRefresh.IsCompleted.Should().BeTrue("a loop that never ran does not hold a waiter");
    }

    private PolledGroups<bool> New() => new(_values.Keys.ToArray(), (group, _) => _failing.Contains(group) ? throw new InvalidOperationException("source down") : ValueTask.FromResult(_values[group]), Interval, _clock);
}
