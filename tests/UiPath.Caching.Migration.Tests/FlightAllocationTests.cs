using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

[Collection(AllocationCollection.Name)]
public sealed class FlightAllocationTests
{
    private static object? _sink;

    [Fact]
    public void A_flight_of_async_callers_costs_no_more_than_the_task_source_and_load_it_replaced()
    {
        var token = CancellationToken.None;
        var replaced = Bytes(() => new ReplacedLoad(new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously).Task, token));
        var flight = Bytes(() =>
        {
            // What an async leader does to its flight: mark the generator, with no blocking caller to join.
            var load = new SharedLoad<Item?>(token);
            load.GeneratorStarted();
            load.GeneratorEnded();
            load.Join(null);
            load.Leave(null);
            return load;
        });

        TestContext.Current.TestOutputHelper?.WriteLine($"bytes per flight: task source and load {replaced}, flight {flight}");
        flight.Should().BeLessThanOrEqualTo(replaced);
    }

    [Fact]
    public void Only_a_blocking_caller_that_joins_gives_a_flight_its_waiters_state()
    {
        var load = new SharedLoad<Item?>(CancellationToken.None);
        load.GeneratorStarted();
        load.Join(null);
        load.GeneratorEnded();
        load.HasSyncWaiters.Should().BeFalse();

        using var budget = new SyncBudget(new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.FromSeconds(5), CancellationToken.None);
        load.Join(budget);
        load.HasSyncWaiters.Should().BeTrue();
        load.Leave(budget);
    }

    private static long Bytes(Func<object> make)
    {
        const int Calls = 1000;
        for (var i = 0; i < Calls; i++)
        {
            _sink = make();
        }

        var best = long.MaxValue;
        for (var run = 0; run < 5; run++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < Calls; i++)
            {
                _sink = make();
            }

            best = Math.Min(best, (GC.GetAllocatedBytesForCurrentThread() - before) / Calls);
        }

        _sink = null;
        return best;
    }

    /// <summary>The shape of a flight before the sync budget: a task source plus a load that held its task and the leader's token.</summary>
    private sealed class ReplacedLoad(Task<Item?> task, CancellationToken leaderToken)
    {
        public Task<Item?> Task { get; } = task;

        public CancellationToken LeaderToken { get; } = leaderToken;
    }
}
