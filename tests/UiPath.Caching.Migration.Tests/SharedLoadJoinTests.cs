using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A blocking caller's budget stops while the load it joined generates, in either order of the join and the mark.</summary>
public sealed class SharedLoadJoinTests
{
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(5);

    // An hour-long cap tells a stopped budget (it sleeps the cap) from a running one (it sleeps what is left).
    private static readonly TimeSpan Cap = TimeSpan.FromHours(1);

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void A_caller_that_joins_while_the_load_generates_is_stopped_until_the_generator_ends()
    {
        var load = new SharedLoad<Item?>(CancellationToken.None);
        using var budget = Started();
        load.GeneratorStarted();

        load.Join(budget);
        budget.Slice().Should().Be(Cap);

        load.GeneratorEnded();
        budget.Slice().Should().Be(Budget);
        load.Leave(budget);
    }

    [Fact]
    public void A_caller_that_joined_before_the_generator_starts_is_stopped_by_the_mark_and_resumed_by_the_end()
    {
        var load = new SharedLoad<Item?>(CancellationToken.None);
        using var budget = Started();
        load.Join(budget);
        budget.Slice().Should().Be(Budget);

        load.GeneratorStarted();
        budget.Slice().Should().Be(Cap);

        load.GeneratorEnded();
        budget.Slice().Should().Be(Budget);
        load.Leave(budget);
    }

    [Fact]
    public void A_caller_that_leaves_while_the_load_generates_takes_its_budget_back()
    {
        var load = new SharedLoad<Item?>(CancellationToken.None);
        using var budget = Started();
        load.Join(budget);
        load.GeneratorStarted();

        load.Leave(budget);

        budget.Slice().Should().Be(Budget);
    }

    private SyncBudget Started()
    {
        var budget = new SyncBudget(_clock, Budget, Cap, CancellationToken.None);
        budget.Start(new Route(RoutePath.Library, Route.Flag));
        return budget;
    }
}
