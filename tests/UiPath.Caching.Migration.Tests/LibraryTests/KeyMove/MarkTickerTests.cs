using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The ticker keeps a mark fresh for the whole fleet with one raise per tick, and lets an idle application rest.</summary>
public sealed class MarkTickerTests
{
    private readonly ManualTimeProvider _time = new(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_fleet_sends_one_raise_per_tick_and_keeps_the_mark_when_a_node_stops()
    {
        const int nodes = 20;
        var server = new FakeMarkServer(_time);
        var tickers = Enumerable.Range(0, nodes).Select(i => Ticker(Source(server, "n" + i), moving: true)).ToList();
        await Source(server).ReadAsync(RecordSide.Dst, Ct);
        var id = server.Id;
        await RoundAsync(tickers);

        for (var round = 0; round < 30; round++)
        {
            var before = server.Raises;
            if (round == 10)
            {
                // The first node is the one that raises.
                await tickers[0].DisposeAsync();
                tickers.RemoveAt(0);
            }

            await RoundAsync(tickers);

            (server.Raises - before).Should().BeInRange(round == 10 ? 0 : 1, 2);
        }

        server.Id.Should().Be(id);
    }

    [Fact]
    public async Task An_idle_host_sends_nothing_once_the_last_read_is_a_minute_old()
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        List<MarkTicker> ticker = [Ticker(source, moving: false)];

        await RoundAsync(ticker);
        server.Commands.Should().BeEmpty("no generation was read yet");

        var read = await source.ReadAsync(RecordSide.Dst, Ct);
        for (var round = 0; round < 29; round++)
        {
            await RoundAsync(ticker);
        }

        server.Raises.Should().BeGreaterThan(20);
        server.Id.Should().Be(read!.Value.ReplicationId);
        await RoundAsync(ticker);
        await RoundAsync(ticker);
        server.Commands.Clear();
        await RoundAsync(ticker);

        server.Commands.Should().BeEmpty("a raise of the ticker is no read of a generation");
    }

    [Fact]
    public async Task A_missing_mark_is_left_to_the_next_read()
    {
        var server = new FakeMarkServer(_time);
        List<MarkTicker> ticker = [Ticker(Source(server), moving: true)];

        await RoundAsync(ticker);
        await RoundAsync(ticker);

        server.Raises.Should().Be(0, "no ticker brings back a mark that is gone");
    }

    [Fact]
    public async Task Two_tickers_that_saw_the_same_time_give_one_raise()
    {
        var server = new FakeMarkServer(_time);
        List<MarkTicker> tickers = [Ticker(Source(server, "n1"), moving: true), Ticker(Source(server, "n2"), moving: true)];
        await Source(server).ReadAsync(RecordSide.Dst, Ct);
        await RoundAsync(tickers);
        _time.Advance(MarkTicker.Interval);
        var other = Task.CompletedTask;
        OnceBefore(server, "RAISE", () => other = tickers[1].TickAsync(0, Ct));
        var before = server.Writes;

        await tickers[0].TickAsync(0, Ct);
        await other;

        (server.Writes - before).Should().Be(1);

        // The first one remembers what the other wrote, so its next look is the one that raises.
        _time.Advance(MarkTicker.Interval);
        await tickers[0].TickAsync(0, Ct);
        (server.Writes - before).Should().Be(2);
    }

    [Fact]
    public async Task A_mark_that_goes_between_the_look_and_the_raise_stays_gone()
    {
        var server = new FakeMarkServer(_time);
        List<MarkTicker> ticker = [Ticker(Source(server), moving: true)];
        await Source(server).ReadAsync(RecordSide.Dst, Ct);
        await RoundAsync(ticker);
        OnceBefore(server, "RAISE", server.Delete);

        await RoundAsync(ticker);
        await RoundAsync(ticker);

        server.Fields.Should().BeEmpty();
    }

    [Theory]
    [InlineData("LOOK")]
    [InlineData("RAISE")]
    public async Task A_failed_tick_does_not_throw_and_the_next_one_tries_again(string failing)
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        List<MarkTicker> ticker = [Ticker(source, moving: true)];
        await source.ReadAsync(RecordSide.Dst, Ct);
        await RoundAsync(ticker);
        server.Before = command =>
        {
            if (command == failing)
            {
                throw new TimeoutException();
            }
        };
        await RoundAsync(ticker);
        server.Before = null;
        var before = server.Raises;

        await RoundAsync(ticker);

        server.Raises.Should().Be(before + 1);
    }

    [Fact]
    public async Task The_loop_ticks_every_two_seconds_and_ends_with_the_node()
    {
        var server = new FakeMarkServer(_time);
        var looked = new SemaphoreSlim(0);
        server.Before = command =>
        {
            if (command == "LOOK")
            {
                looked.Release();
            }
        };
        var ticker = Ticker(Source(server), moving: true);
        ticker.Start();

        _time.PeriodicTimerCount(MarkTicker.Interval).Should().Be(1);
        for (var tick = 0; tick < 3; tick++)
        {
            _time.Advance(MarkTicker.Interval);
            (await looked.WaitAsync(TimeSpan.FromSeconds(30), Ct)).Should().BeTrue();
        }

        await ticker.DisposeAsync();

        _time.PeriodicTimerCount(MarkTicker.Interval).Should().Be(0);
    }

    [Fact]
    public async Task A_look_that_fails_while_the_node_stops_does_not_fail_the_stop()
    {
        var server = new FakeMarkServer(_time);
        var looked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        server.Before = _ =>
        {
            looked.TrySetResult();
            release.Wait(TimeSpan.FromSeconds(30), Ct);
            throw new RedisConnectionException(ConnectionFailureType.ConnectionDisposed, CommandFlags.None, "gone");
        };
        var ticker = Ticker(Source(server), moving: true);
        ticker.Start();
        _time.Advance(MarkTicker.Interval);
        await looked.Task.WaitAsync(TimeSpan.FromSeconds(30), Ct);

        var stop = ticker.DisposeAsync().AsTask();
        release.Set();

        await stop.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        server.Commands.Should().Equal("LOOK");
        _time.PeriodicTimerCount(MarkTicker.Interval).Should().Be(0);
    }

    [Fact]
    public async Task A_ticker_that_never_started_can_be_disposed()
    {
        var server = new FakeMarkServer(_time);
        var ticker = Ticker(Source(server), moving: true);

        await ticker.DisposeAsync();

        server.Commands.Should().BeEmpty();
        _time.HasTimers.Should().BeFalse();
    }

    private static void OnceBefore(FakeMarkServer server, string command, Action action) => server.Before = sent =>
    {
        if (sent == command)
        {
            server.Before = null;
            action();
        }
    };

    // One look of every node, spread over the two seconds as nodes that started at different times.
    private async Task RoundAsync(List<MarkTicker> tickers)
    {
        foreach (var ticker in tickers)
        {
            _time.Advance(MarkTicker.Interval / tickers.Count);
            await ticker.TickAsync(0, Ct);
        }
    }

    private MarkedGenerationSource Source(FakeMarkServer server, string node = "n1") => new(_ => server.Mark, node, _time);

    private MarkTicker Ticker(MarkedGenerationSource source, bool moving) => new(source, [RecordSide.Dst], () => moving, _time);
}
