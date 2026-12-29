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

        server.Raises.Should().Be(0, "a ticker would bring back a mark that the end of the move removed");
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
    }

    [Fact]
    public async Task A_ticker_that_never_started_can_be_disposed() => await Ticker(Source(new FakeMarkServer(_time)), moving: true).DisposeAsync();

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
