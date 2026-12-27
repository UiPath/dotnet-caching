using System.Runtime.CompilerServices;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.Support;

public abstract class RouterTestBase : IAsyncDisposable
{
    private readonly List<TestNode> _nodes = [];
    private readonly List<IAsyncDisposable> _owned = [];

    protected RouterTestBase()
    {
        Clock.TimersChanged += Changes.Pulse;
    }

    internal ManualTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 11, 18, 12, 0, 0, TimeSpan.Zero));

    internal TestSignal Changes { get; } = new();

    internal FakeBus Bus { get; } = new();

    internal Dictionary<string, Item> Store { get; } = [];

    internal string CacheName { get; } = $"cache{Guid.NewGuid():N}"[..14];

    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }

        foreach (var owned in _owned)
        {
            await owned.DisposeAsync();
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>Waits for the library; a start that failed, before or during the wait, fails it at once with that error, since the retry waits on a clock the test may never advance.</summary>
    internal static async Task WaitForLibraryAsync(IRouter router, CancellationToken token)
    {
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Changed(RouterMode mode, RouterModeReason reason)
        {
            if (mode == RouterMode.Library)
            {
                ready.TrySetResult();
            }
        }

        void Failed(Exception exception) => ready.TrySetException(exception);

        var core = (router as Router)?.Core;
        router.ModeChanged += Changed;
        core?.StartFailed += Failed;

        try
        {
            Changed(router.Mode, router.ModeReason);
            if (core?.LastStartFailure is { } failure)
            {
                Failed(failure);
            }

            await ready.Task.WaitAsync(token);
        }
        finally
        {
            router.ModeChanged -= Changed;
            core?.StartFailed -= Failed;
        }
    }

    /// <summary>Waits for <paramref name="task"/> in real time for at most <paramref name="bound"/> (20 seconds by default) and fails the test with <paramref name="what"/> when it is still running, so a hang names itself.</summary>
    internal static async Task BoundedAsync(Task task, string what, TimeSpan? bound = null)
    {
        var limit = bound ?? TimeSpan.FromSeconds(20);
        try
        {
            await task.WaitAsync(limit, Ct);
        }
        catch (TimeoutException)
        {
            throw new Xunit.Sdk.XunitException($"Still waiting after {limit.TotalSeconds:0} seconds for {what}.");
        }
    }

    internal static async Task<T> BoundedAsync<T>(Task<T> task, string what, TimeSpan? bound = null)
    {
        await BoundedAsync((Task)task, what, bound);
        return await task;
    }

    internal static Task<RouterMode> NextMode(TestNode node)
    {
        var next = new TaskCompletionSource<RouterMode>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Router.ModeChanged += (mode, _) => next.TrySetResult(mode);
        return next.Task;
    }

    internal static Task RunBackgroundAsync(TestNode node, TimeSpan step) =>
        node.Time.AdvanceUntilAsync(node.Core.DrainAsync(), step, Ct);

    /// <summary>Moves the clock one poll interval on and waits until the node's flag read has changed what the router sees.</summary>
    internal async Task PollFlagAsync(TestNode node, TimeSpan? interval = null)
    {
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void Seen() => changed.TrySetResult();
        node.Core.BypassFlag!.Changed += Seen;
        try
        {
            Clock.Advance(interval ?? TestNode.FlagInterval);
            await changed.Task.WaitAsync(Ct);
        }
        finally
        {
            node.Core.BypassFlag.Changed -= Seen;
        }
    }

    internal Task UntilAsync(Func<bool> condition, [CallerArgumentExpression(nameof(condition))] string conditionExpression = "") =>
        Changes.UntilAsync(condition, conditionExpression, Ct);

    /// <summary>Hands a node to the test base, which disposes it when the test ends.</summary>
    internal TNode Own<TNode>(TNode node)
        where TNode : IAsyncDisposable
    {
        _owned.Add(node);
        return node;
    }

    internal TestNode NewNode(
        Func<string, bool>? useLibrary = null,
        TimeSpan? localCap = null,
        TimeSpan? pendingWindow = null,
        string? cacheName = null,
        TimeSpan? defaultExpiry = null,
        TestNode? sharing = null,
        IPathClient<Item>? library = null,
        Func<CancellationToken, ValueTask<bool>>? bypass = null,
        TimeSpan? bypassInterval = null,
        TimeSpan? sourceTimeout = null,
        Func<LibraryParts>? lazyLibrary = null,
        Func<CancellationToken, Task<LibraryParts>>? lazyLibraryAsync = null,
        TimeSpan? startBound = null,
        TimeSpan? cleanupBound = null,
        Func<string>? version = null,
        bool cacheNulls = false,
        IChannelBridge? bridge = null,
        string? bridgeOrigin = null,
        Func<string, bool>? cutoverWhen = null,
        ICutoverStore? cutoverStore = null,
        string? scope = null,
        SignalingTimeProvider? time = null,
        TopicKey? directTopic = null,
        bool withoutSource = false,
        MoveRoutes? moves = null)
    {
        var node = TestNode.Create(Bus, Clock, Store, cacheName ?? CacheName, useLibrary, localCap, pendingWindow, defaultExpiry: defaultExpiry, sharedCore: sharing?.Core, library: library, bypass: bypass, bypassInterval: bypassInterval, sourceTimeout: sourceTimeout, lazyLibrary: lazyLibrary, lazyLibraryAsync: lazyLibraryAsync, startBound: startBound, cleanupBound: cleanupBound, version: version, cacheNulls: cacheNulls, bridge: bridge, bridgeOrigin: bridgeOrigin, cutoverWhen: cutoverWhen, cutoverStore: cutoverStore, scope: scope, time: time, directTopic: directTopic, withoutSource: withoutSource, moves: moves);
        node.SourceBackend.Changes = Changes;
        node.LibraryBackend.Changes = Changes;
        node.Router.ModeChanged += (_, _) => Changes.Pulse();
        _nodes.Add(node);
        return node;
    }

    internal LibraryParts Parts(FakeMigrationCache store, IReadOnlyList<IHostedService>? started = null)
    {
        var source = new Uri($"urn:lazy-{Guid.NewGuid():N}");
        return new LibraryParts(
            store,
            new FakeConnection(),
            Bus.For(source),
            new CacheEventFactory(Options.Create(new CacheOptions { SourceUri = source })),
            source,
            () => TimeSpan.FromSeconds(30),
            started);
    }
}
