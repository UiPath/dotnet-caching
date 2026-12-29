using System.Reflection;
using UiPath.Caching.Tests;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The shared loads of the router's caches, which also know when the token of the caller that runs the load was cancelled.</summary>
public abstract class RoutedCancelledSharedLoadContract : CancelledSharedLoadContract
{
    /// <summary>The name of the cache, which its counters carry.</summary>
    protected abstract string Name { get; }

    [Fact]
    public async Task A_waiter_outlives_any_number_of_leaders_whose_own_token_was_cancelled()
    {
        var hook = HookLoads();
        var own = new GatedLoad(value: "own", open: true);
        var leaders = new List<Task>();
        var leader = new CancellationTokenSource();
        leaders.Add(LoadAsync(WaitForCancellationAsync, leader.Token));
        var waiter = LoadAsync(own.RunAsync, Ct);

        for (var load = 2; load <= 5; load++)
        {
            var next = new CancellationTokenSource();
            var joined = hook.TakeOver(() => leaders.Add(LoadAsync(WaitForCancellationAsync, next.Token)));
            await leader.CancelAsync();
            await Task.WhenAny(joined, waiter).WaitAsync(Ct);
            leader.Dispose();
            leader = next;
        }

        await leader.CancelAsync();
        leader.Dispose();

        (await waiter.WaitAsync(Ct)).Should().Be("own");
        leaders.Should().HaveCount(5);
        foreach (var cancelled in leaders)
        {
            await Throws<OperationCanceledException>(cancelled);
        }
    }

    [Fact]
    public async Task A_waiter_that_loads_for_itself_counts_one_factory_run()
    {
        using var meters = new MeterCollector(Name);
        var shared = new GatedLoad(Cancelled());
        var first = LoadAsync(shared.RunAsync, CancellationToken.None);
        var waiter = LoadAsync(new GatedLoad(value: "own", open: true).RunAsync, Ct);
        shared.Open();

        (await waiter).Should().Be("own");
        await Throws<OperationCanceledException>(first);
        meters.Count(RouterTelemetry.RouterFactoryRuns).Should().Be(2, "one run of the first caller and one of the waiter");
    }

    private protected static RunTableHook Hook(object cache)
    {
        var hook = new RunTableHook();
        var flights = cache.GetType().GetField("_flights", BindingFlags.Instance | BindingFlags.NonPublic)!;
        flights.SetValue(cache, Activator.CreateInstance(flights.FieldType, hook.Comparer<string>()));
        return hook;
    }

    private static async Task<string?> WaitForCancellationAsync(CancellationToken token)
    {
        await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
        return null;
    }
}

public sealed class RoutedCacheCancelledSharedLoadTests : RoutedCancelledSharedLoadContract, IAsyncDisposable
{
    private readonly Host _host = new();
    private readonly TestNode _node;

    public RoutedCacheCancelledSharedLoadTests() => _node = _host.Open();

    protected override string Name => _host.CacheName;

    public ValueTask DisposeAsync() => _host.DisposeAsync();

    [Fact]
    public async Task A_waiter_that_loads_again_takes_a_value_that_only_the_local_tier_holds()
    {
        var node = _host.Open(TimeSpan.FromMinutes(1));
        var hook = Hook(node.Cache);
        var shared = new GatedLoad(Cancelled());
        var first = node.Cache.GetOrAddAsync("k", async ct => new Item((await shared.RunAsync(ct))!), default, CancellationToken.None).AsTask();
        var runs = 0;
        Task<Item?> LoadMemoryOnlyAsync() => ((ICache<Item>)node.Cache).GetOrAddWithExpirationAsync(
            "k",
            _ =>
            {
                runs++;
                return Task.FromResult(new GeneratedValue<Item>(new Item($"run {runs}")) { Storage = GeneratedStorage.MemoryOnly });
            },
            Ct).AsTask();
        var waiter = LoadMemoryOnlyAsync();
        Task<Item?>? other = null;
        _ = hook.TakeOver(() => other = LoadMemoryOnlyAsync());
        shared.Open();

        (await waiter).Should().Be(new Item("run 1"));
        (await other!).Should().Be(new Item("run 1"));
        runs.Should().Be(1);
        await Throws<OperationCanceledException>(first);
    }

    protected override async Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token) =>
        (await _node.Cache.GetOrAddAsync("k", async ct => new Item((await generator(ct))!), default, token))?.Name;

    private protected override RunTableHook HookLoads() => Hook(_node.Cache);

    private sealed class Host : RouterTestBase
    {
        public TestNode Open(TimeSpan localCap = default) => NewNode(localCap: localCap);
    }
}

public sealed class RoutedHashCacheCancelledSharedLoadTests : RoutedCancelledSharedLoadContract, IAsyncDisposable
{
    private readonly HashTestNode _node = HashTestNode.Create(new ManualTimeProvider(DateTimeOffset.UnixEpoch), $"cache{Guid.NewGuid():N}"[..14]);

    protected override string Name => _node.CacheName;

    public ValueTask DisposeAsync() => _node.DisposeAsync();

    protected override async Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token)
    {
        var hash = await _node.Surface.GetOrAddAsync("k", async ct => new Dictionary<string, Item?> { ["f"] = new Item((await generator(ct))!) }, token);
        return hash["f"]!.Name;
    }

    private protected override RunTableHook HookLoads() => Hook(_node.Cache);
}
