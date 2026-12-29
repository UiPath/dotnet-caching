using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>What the callers that share one load get when its generator ends cancelled and none of them asked for that, the same for every cache that shares loads.</summary>
public abstract class CancelledSharedLoadContract
{
    private const int Waiters = 20;

    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_waiter_loads_with_its_own_generator_when_the_load_was_cancelled(bool liveToken)
    {
        using var live = new CancellationTokenSource();
        var shared = new GatedLoad(Cancelled());
        var own = new GatedLoad(value: "own", open: true);

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiter = LoadAsync(own.RunAsync, liveToken ? live.Token : CancellationToken.None);
        shared.Open();

        (await waiter.WaitAsync(Ct)).Should().Be("own");
        await Throws<OperationCanceledException>(first);
        shared.Runs.Should().Be(1);
        own.Runs.Should().Be(1);
    }

    [Fact]
    public async Task Many_waiters_of_a_cancelled_load_share_one_more_generator_run()
    {
        var shared = new GatedLoad(Cancelled());
        var own = new GatedLoad(value: "own", open: true);

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiters = Enumerable.Range(0, Waiters).Select(_ => LoadAsync(own.RunAsync, Ct)).ToArray();
        shared.Open();

        (await Task.WhenAll(waiters).WaitAsync(Ct)).Should().AllBe("own");
        await Throws<OperationCanceledException>(first);
        own.Runs.Should().Be(1);
    }

    [Fact]
    public async Task A_waiter_whose_own_token_is_cancelled_gets_its_cancellation_at_once_and_starts_nothing()
    {
        using var leaves = new CancellationTokenSource();
        var shared = new GatedLoad(Cancelled());
        var own = new GatedLoad(value: "own", open: true);

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiter = LoadAsync(own.RunAsync, leaves.Token);
        await leaves.CancelAsync();

        await Throws<OperationCanceledException>(waiter);
        first.IsCompleted.Should().BeFalse();
        shared.Open();
        await Throws<OperationCanceledException>(first);
        own.Runs.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failure_or_a_timeout_that_reads_as_a_cancellation_reaches_every_waiter(bool timeout)
    {
        Exception failure = timeout
            ? new TaskCanceledException("the request timed out", new TimeoutException("the request timed out"))
            : new InvalidOperationException("the origin is down");
        var shared = new GatedLoad(failure);
        var own = new GatedLoad(value: "own", open: true);

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiters = Enumerable.Range(0, Waiters).Select(_ => LoadAsync(own.RunAsync, Ct)).ToArray();
        shared.Open();

        foreach (var caller in waiters.Append(first))
        {
            (await Record.ExceptionAsync(() => caller.WaitAsync(Ct))).Should().BeOfType(failure.GetType());
        }

        shared.Runs.Should().Be(1);
        own.Runs.Should().Be(0);
    }

    [Fact]
    public async Task A_waiter_that_came_to_run_its_own_generator_gets_its_cancellation_and_runs_it_once()
    {
        var shared = new GatedLoad(Cancelled());
        var own = new GatedLoad(Cancelled(), open: true);

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiter = LoadAsync(own.RunAsync, Ct);
        shared.Open();

        await Throws<OperationCanceledException>(waiter);
        await Throws<OperationCanceledException>(first);
        own.Runs.Should().Be(1);
    }

    [Fact]
    public async Task Every_waiter_of_a_generator_that_always_ends_cancelled_ends()
    {
        var shared = new GatedLoad(Cancelled());
        var own = Enumerable.Range(0, Waiters).Select(_ => new GatedLoad(Cancelled(), open: true)).ToArray();

        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        await shared.Entered.WaitAsync(Ct);
        var waiters = own.Select(load => LoadAsync(load.RunAsync, Ct)).ToArray();
        shared.Open();

        foreach (var caller in waiters.Append(first))
        {
            await Throws<OperationCanceledException>(caller);
        }

        own.Should().OnlyContain(load => load.Runs <= 1);
    }

    [Fact]
    public async Task A_waiter_gets_the_cancellation_of_the_third_load_it_waited_for()
    {
        var hook = HookLoads();
        var shared = new GatedLoad(Cancelled());
        var own = new GatedLoad(value: "own", open: true);
        var fourth = new GatedLoad(value: "fourth", open: true);
        var starters = new List<Task> { LoadAsync(shared.RunAsync, CancellationToken.None) };
        await shared.Entered.WaitAsync(Ct);
        var waiter = LoadAsync(own.RunAsync, Ct);

        for (var load = 2; load <= 3; load++)
        {
            var next = new GatedLoad(Cancelled());
            var joined = hook.TakeOver(() => starters.Add(LoadAsync(next.RunAsync, CancellationToken.None)));
            shared.Open();
            await Task.WhenAny(joined, waiter).WaitAsync(Ct);
            shared = next;
        }

        _ = hook.TakeOver(() => starters.Add(LoadAsync(fourth.RunAsync, CancellationToken.None)));
        shared.Open();

        await Throws<OperationCanceledException>(waiter);
        starters.Should().HaveCount(3);
        foreach (var starter in starters)
        {
            await Throws<OperationCanceledException>(starter);
        }

        own.Runs.Should().Be(0);
        fourth.Runs.Should().Be(0);
    }

    /// <summary>The cancellation of a source the cache never saw.</summary>
    internal static OperationCanceledException Cancelled() => new(new CancellationToken(canceled: true));

    internal static async Task Throws<TException>(Task caller)
        where TException : Exception =>
        await caller.Awaiting(task => task.WaitAsync(Ct)).Should().ThrowAsync<TException>();

    /// <summary>One get-or-add of the test's key.</summary>
    protected abstract Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token);

    /// <summary>Puts a hook on the lookups of the cache's shared loads.</summary>
    private protected abstract RunTableHook HookLoads();

    /// <summary>A generator that waits for the test, then fails or returns its value.</summary>
    internal sealed class GatedLoad
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Exception? _failure;
        private readonly string? _value;
        private int _runs;

        public GatedLoad(Exception? failure = null, string? value = null, bool open = false)
        {
            _failure = failure;
            _value = value;
            if (open)
            {
                Open();
            }
        }

        public int Runs => Volatile.Read(ref _runs);

        public Task Entered => _entered.Task;

        public void Open() => _gate.TrySetResult();

        public async Task<string?> RunAsync(CancellationToken _)
        {
            Interlocked.Increment(ref _runs);
            _entered.TrySetResult();
            await _gate.Task.WaitAsync(Ct);
            return _failure is null ? _value : throw _failure;
        }
    }
}
