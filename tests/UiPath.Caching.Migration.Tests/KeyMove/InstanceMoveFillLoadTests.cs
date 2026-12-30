using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A whole move and a whole way back while both nodes read through the cache and the data behind it changes.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveFillLoadTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task No_call_returns_a_value_older_than_the_last_acknowledged_change_through_a_whole_move()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await using var load = new FillLoad(fleet);
        await CopyingAsync(fleet, load);
        await CopiedAsync(fleet, load);

        await fleet.SetFlagAsync(Done);
        await load.AdvanceAsync(KeyMoveStates.Done, MoverPasses.Forward);
        await load.StageAsync("done", twoCopies: false);

        load.Violations.Should().BeEmpty(fleet.Diagnostics());
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, KeyMoveStates.Copying, KeyMoveStates.Copied)]
    [InlineData(KeyMoveStates.Copied, KeyMoveStates.Copied)]
    public async Task No_call_returns_a_value_older_than_the_last_acknowledged_change_through_a_whole_way_back(string from, params string[] back)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await using var load = new FillLoad(fleet);
        await CopyingAsync(fleet, load);
        if (from == KeyMoveStates.Copied)
        {
            await CopiedAsync(fleet, load);
        }

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        foreach (var stage in back)
        {
            await load.AdvanceAsync(stage, MoverPasses.Reverse);
            await load.StageAsync("reverse " + stage, twoCopies: true);
        }

        await load.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await load.StageAsync("back", twoCopies: false);

        load.Violations.Should().BeEmpty(fleet.Diagnostics());
    }

    private static async Task CopyingAsync(InstanceMoveFleet fleet, FillLoad load)
    {
        await load.StageAsync("off", twoCopies: false);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await load.AdvanceAsync(KeyMoveStates.Preparing, MoverPasses.Forward);
        await load.StageAsync("preparing", twoCopies: false);
        await load.AdvanceAsync(KeyMoveStates.Copying, MoverPasses.Forward);
        await load.StageAsync("copying", twoCopies: true);
    }

    private static async Task CopiedAsync(InstanceMoveFleet fleet, FillLoad load)
    {
        await fleet.SetFlagAsync(Copied);
        await load.AdvanceAsync(KeyMoveStates.Copied, MoverPasses.Forward);
        await load.StageAsync("copied", twoCopies: true);
    }

    /// <summary>
    /// Data that changes, and both nodes reading it through the cache. In a state with two copies a change runs at the same
    /// time as the generators of its key. Elsewhere a fill is not checked, so there and between the states it waits for them.
    /// </summary>
    private sealed class FillLoad(InstanceMoveFleet fleet) : IAsyncDisposable
    {
        private const int Keys = 4;
        private const int Rounds = 25;

        private readonly int[] _data = new int[Keys];
        private readonly int[] _acknowledged = new int[Keys];
        private readonly SemaphoreSlim[] _alone = [.. Enumerable.Range(0, Keys).Select(_ => new SemaphoreSlim(1, 1))];
        private int _stage;

        public ConcurrentQueue<string> Violations { get; } = new();

        /// <summary>Loads the state the group is in, then checks that it stores a fill and refuses an overtaken one.</summary>
        public async Task StageAsync(string at, bool twoCopies)
        {
            await RunAsync(at, twoCopies, round => round < Rounds);
            var round = _stage++;
            await StoredAsync($"items:fresh:{round}", at);
            if (twoCopies)
            {
                await OvertakenAsync($"items:overtaken:{round}", at);
            }
        }

        /// <summary>Takes the move on under load.</summary>
        public async Task AdvanceAsync(string stage, string direction)
        {
            using var arrived = new CancellationTokenSource();
            var running = Task.Run(() => RunAsync("on the way to " + stage, overlap: false, _ => !arrived.IsCancellationRequested), Ct);
            try
            {
                await fleet.AdvanceAsync(stage, direction, steps: 90);
            }
            finally
            {
                await arrived.CancelAsync();
                await fleet.WithRunningClockAsync(running);
            }
        }

        /// <summary>A write that met a change of the state may have an unknown outcome, and a node that stops waits for its key by this clock.</summary>
        public ValueTask DisposeAsync()
        {
            fleet.Clock.Advance(TimeSpan.FromMinutes(5));
            return ValueTask.CompletedTask;
        }

        private static string Name(int key) => $"items:load:{key}";

        private static async Task RepeatAsync(Func<int, Task> step, Func<int, bool> more)
        {
            for (var round = 0; more(round); round++)
            {
                await step(round);
                await Task.Yield();
            }
        }

        private Task RunAsync(string at, bool overlap, Func<int, bool> more) => Task.WhenAll(Enumerable.Range(0, Keys).SelectMany(key => new[]
        {
            RepeatAsync(round => ChangeAsync(key, round, overlap), more),
            RepeatAsync(_ => ReadAsync(key, node: 0, at, overlap), more),
            RepeatAsync(_ => ReadAsync(key, node: 1, at, overlap), more),
        }));

        // One writer for each key, so the versions are acknowledged in their order.
        private async Task ChangeAsync(int key, int round, bool overlap)
        {
            await (overlap ? Task.CompletedTask : _alone[key].WaitAsync(Ct));
            try
            {
                var version = Interlocked.Increment(ref _data[key]);
                var cache = fleet.Cache(round % 2);
                var acknowledged = round % 3 == 0
                    ? await cache.SetAsync(Name(key), new Item($"{version}"), token: Ct)
                    : await cache.RemoveAsync(Name(key), Ct);
                if (acknowledged)
                {
                    Volatile.Write(ref _acknowledged[key], version);
                }
            }
            finally
            {
                if (!overlap)
                {
                    _alone[key].Release();
                }
            }
        }

        private async Task ReadAsync(int key, int node, string at, bool overlap)
        {
            await (overlap ? Task.CompletedTask : _alone[key].WaitAsync(Ct));
            try
            {
                var floor = Volatile.Read(ref _acknowledged[key]);
                var read = await fleet.Cache(node).GetOrAddAsync(Name(key), _ => GenerateAsync(key), token: Ct);
                if (read is null || int.Parse(read.Name, System.Globalization.CultureInfo.InvariantCulture) < floor)
                {
                    Violations.Enqueue($"{at}: node {node} read {read?.Name ?? "nothing"} under {Name(key)}, last acknowledged {floor}");
                }
            }
            finally
            {
                if (!overlap)
                {
                    _alone[key].Release();
                }
            }
        }

        // Reads the data first and takes some round trips after it, so that a change can come between it and the fill.
        private async Task<Item?> GenerateAsync(int key)
        {
            var version = Volatile.Read(ref _data[key]);
            for (var i = 0; i < 3; i++)
            {
                await fleet.Cache(0).GetAsync("items:other", Ct);
            }

            return new Item($"{version}");
        }

        private async Task StoredAsync(string key, string at)
        {
            var runs = 0;
            for (var i = 0; i < 4; i++)
            {
                await fleet.Cache(i % 2).GetOrAddAsync(key, _ => Task.FromResult<Item?>(new Item($"{++runs}")), token: Ct);
            }

            if (runs != 1)
            {
                Violations.Enqueue($"{at}: the generator of {key} ran {runs} times");
            }
        }

        private async Task OvertakenAsync(string key, string at)
        {
            await fleet.Cache(0).GetOrAddAsync(
                key,
                async _ =>
                {
                    (await fleet.Cache(1).RemoveAsync(key, Ct)).Should().BeTrue();
                    return new Item("older");
                },
                token: Ct);
            if (await fleet.Cache(1).GetAsync(key, Ct) is { } stored)
            {
                Violations.Enqueue($"{at}: {key} holds {stored.Name} after its removal");
            }
        }
    }
}
