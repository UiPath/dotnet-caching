using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>Which awaited writes of a key count as overlapping, and that a write which ends in any way counts no more.</summary>
public class AwaitedWritesTests
{
    public enum Ending
    {
        BeforeThrows,
        WriteThrows,
        WriteFaults,
        CancelledWhileWaiting,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Ending.BeforeThrows, false)]
    [InlineData(Ending.BeforeThrows, true)]
    [InlineData(Ending.WriteThrows, false)]
    [InlineData(Ending.WriteThrows, true)]
    [InlineData(Ending.WriteFaults, false)]
    [InlineData(Ending.WriteFaults, true)]
    [InlineData(Ending.CancelledWhileWaiting, true)]
    public async Task A_write_that_does_not_end_well_is_no_longer_in_flight(Ending ending, bool batch)
    {
        var writes = Create();
        var background = new TaskCompletionSource();
        using var cancel = new CancellationTokenSource();
        if (ending == Ending.CancelledWhileWaiting)
        {
            writes.TryReserve("k").Should().BeTrue();
            writes.Run("k", background, static _ => true, static async (b, _) => await b.Task);
        }

        Action<int>? before = ending == Ending.BeforeThrows ? static _ => throw new InvalidOperationException() : null;
        Func<int, BackgroundWrites.Keeper, ValueTask<bool>> write = ending == Ending.WriteFaults
            ? static async (_, _) =>
            {
                await Task.Yield();
                throw new InvalidOperationException();
            }
            : static (_, _) => throw new InvalidOperationException();
        var failing = WriteAsync().AsTask();
        await cancel.CancelAsync();

        await ((Func<Task>)(() => failing)).Should().ThrowAsync<Exception>();
        background.TrySetResult();
        (await Overlapped(writes, "k")).Should().BeFalse();
        (await Overlapped(writes, "l")).Should().BeFalse();

        ValueTask<bool> WriteAsync() => batch
            ? writes.WriteAsync(["k", "k", "l"], 0, before, write, static (_, written, _) => written, cancel.Token)
            : writes.WriteAsync("k", 0, before, write, static (_, written, _) => written, cancel.Token);
    }

    [Fact]
    public async Task A_write_stays_marked_until_no_write_of_the_key_is_in_flight()
    {
        var writes = Create();
        var (first, second) = (new TaskCompletionSource(), new TaskCompletionSource());
        var one = Overlapped(writes, "k", first.Task);
        var two = Overlapped(writes, "k", second.Task);

        first.SetResult();
        (await one).Should().BeTrue();
        (await Overlapped(writes, "other")).Should().BeFalse();
        second.SetResult();

        (await two).Should().BeTrue("the write it overlapped was answered first");
        (await Overlapped(writes, "k")).Should().BeFalse();
    }

    [Fact]
    public async Task Without_a_shared_tier_no_write_counts_as_overlapping()
    {
        var writes = Create(sharedTier: false);
        var held = new TaskCompletionSource();
        var early = Overlapped(writes, "k", held.Task);

        (await Overlapped(writes, "k")).Should().BeFalse();
        held.SetResult();
        (await early).Should().BeFalse();
        writes.Counting.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_first_background_write_of_a_key_is_refused_beside_a_write_begun_before_it(bool publishes)
    {
        var writes = Create(limit: 1);
        var held = new TaskCompletionSource();
        var early = Overlapped(writes, "k", held.Task);
        bool Reserve(string key) => publishes ? writes.TryReserve(key, publishes: true) : writes.TryReserve(key);

        Reserve("k").Should().BeFalse();
        Reserve("other").Should().BeTrue("the refused reservation gave its place back");
        writes.Release();
        held.SetResult();
        await early;

        Reserve("k").Should().BeTrue();
        writes.Release();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_first_background_write_that_is_not_refused_finds_every_awaited_write_in_the_order(bool batch)
    {
        const int Rounds = 40;
        const int Pairs = 50;
        var missed = 0;
        var writes = NewPairs();
        var turns = new BackgroundWrites.Turn[Pairs];
        var reserved = new bool[Pairs];
        var reached = new[] { -1, -1 };

        // Between two rounds, on one thread: beside a background write that was not refused, no write of the key is in flight outside the order.
        using var barrier = new Barrier(2, _ =>
        {
            for (var i = 0; i < Pairs; i++)
            {
                missed += reserved[i] && !writes[i].TryReserve("k") ? 1 : 0;
                turns[i].Dispose();
            }

            Array.Clear(turns);
            Array.Clear(reserved);
            Array.Fill(reached, -1);
            writes = NewPairs();
        });

        await Task.WhenAll(
            Task.Run(() => Race(0, i => turns[i] = batch ? writes[i].Enter(["k", "l"]) : writes[i].Enter("k")), Ct),
            Task.Run(() => Race(1, i => reserved[i] = writes[i].TryReserve("k")), Ct));

        missed.Should().Be(0);

        static BackgroundWrites[] NewPairs() => [.. Enumerable.Range(0, Pairs).Select(_ => NewPair())];

        // Counting from the start, so that no thread stops to allocate the counters in the middle of the race.
        static BackgroundWrites NewPair()
        {
            var pair = Create();
            pair.Track();
            return pair;
        }

        void Race(int self, Action<int> step)
        {
            for (var round = 0; round < Rounds; round++)
            {
                barrier.SignalAndWait(Ct);
                for (var i = 0; i < Pairs; i++)
                {
                    MeetAt(self, i);
                    step(i);
                }
            }

            barrier.SignalAndWait(Ct);
        }

        // The two threads start each pair together, but neither waits for one that lost its core.
        void MeetAt(int self, int pair)
        {
            Volatile.Write(ref reached[self], pair);
            for (var spins = 0; spins < 1_000 && Volatile.Read(ref reached[1 - self]) < pair; spins++)
            {
                Thread.SpinWait(1);
            }
        }
    }

    [Fact]
    public async Task Batches_that_name_keys_twice_at_the_same_time_leave_nothing_in_flight()
    {
        var registry = new AwaitedWrites();
        registry.Enter(["a", "b", "a", "b"], ordered: false, keeps: true).Should().Equal("a", "b");
        registry.Leave("a", ordered: false);
        registry.Leave("b", ordered: false);

        await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => Task.Run(
            () =>
            {
                for (var i = 0; i < 5000; i++)
                {
                    foreach (var key in registry.Enter(["a", "b", "a", "b", "a"], ordered: false, keeps: false))
                    {
                        registry.Leave(key, ordered: false);
                    }
                }
            },
            Ct)));

        registry.AnyUnordered("a").Should().BeFalse();
        registry.AnyUnordered("b").Should().BeFalse();
        registry.Enter("a", ordered: true, keeps: true);
        registry.Overlapped("a", 0).Should().BeFalse();
        registry.Overlapped("a", 1).Should().BeFalse("the marks went with the last write");
    }

    private static BackgroundWrites Create(int limit = 8, bool sharedTier = true) =>
        new(limit, TimeSpan.FromSeconds(5), "c", NullLogger.Instance, NullTelemetryProvider.Instance, new ManualTimeProvider()) { SharedTier = sharedTier };

    // Writes the key, and tells whether the write overlapped another one.
    private static Task<bool> Overlapped(BackgroundWrites writes, string key, Task? held = null) =>
        writes.WriteAsync(
            key,
            (Key: key, Held: held ?? Task.CompletedTask),
            null,
            static async (s, _) =>
            {
                await s.Held;
                return true;
            },
            static (s, _, keeper) => keeper.Overlapped(s.Key),
            Ct).AsTask();
}
