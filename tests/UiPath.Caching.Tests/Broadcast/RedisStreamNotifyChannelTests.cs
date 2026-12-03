#pragma warning disable CA2012 // NSubstitute setups call the ValueTask-returning members without consuming the result.
using System.Net;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Broadcast;

public class RedisStreamNotifyChannelTests
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly ManualTimeProvider _clock = NewClock();

    [Fact]
    public async Task Incoming_pubsub_message_signals_waiter()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var captured = new TaskCompletionSource<Action<RedisChannel, RedisValue>>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(ci => captured.TrySetResult(ci.Arg<Action<RedisChannel, RedisValue>>()!));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        var capturedHandler = await captured.Task.WaitAsync(token);

        var waitTask = waiter.WaitAsync(token);
        capturedHandler(channel, RedisValue.EmptyString);

        await waitTask.WaitAsync(token);

        waitTask.IsCompletedSuccessfully.Should().BeTrue("the incoming message signals the waiter");
    }

    [Fact]
    public async Task Using_another_channel_unsubscribes_the_old_one_and_subscribes_the_new()
    {
        var token = TestContext.Current.CancellationToken;
        var sharded = RedisChannel.Sharded("notify{1}");
        var literal = RedisChannel.Literal("notify:1");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var subscribedLiteral = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var subscribedSharded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(sharded, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => subscribedSharded.TrySetResult());
        subscriber.When(s => s.SubscribeAsync(literal, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => subscribedLiteral.TrySetResult());

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(sharded, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribedSharded.Task.WaitAsync(token);
        _clock.Advance(100.Milliseconds());

        sut.UseChannel(literal);
        _clock.Advance(10.Milliseconds());

        await subscribedLiteral.Task.WaitAsync(token);
        subscriber.Received(1).Unsubscribe(sharded, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_refusal_the_owner_handles_does_not_deny_the_subscription()
    {
        var token = TestContext.Current.CancellationToken;
        var sharded = RedisChannel.Sharded("notify{1}");
        var literal = RedisChannel.Literal("notify:1");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        subscriber.SubscribeAsync(sharded, Arg.Any<Action<RedisChannel, RedisValue>>())
            .Returns(Task.FromException(StreamsFakes.UnknownCommand()));
        var subscribedLiteral = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(literal, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => subscribedLiteral.TrySetResult());

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        RedisStreamNotifyChannel? sut = null;
        sut = new RedisStreamNotifyChannel(
            sharded,
            redis,
            _fixture.Create<ILogger>(),
            waiter,
            null,
            10.Milliseconds(),
            "self",
            _clock,
            _ =>
        {
            sut!.UseChannel(literal);
            return true;
        });
        using var owned = sut;
        _clock.Advance(10.Milliseconds());
        _clock.Advance(10.Milliseconds());

        await subscribedLiteral.Task.WaitAsync(token);
        waiter.NotifyLive.Should().BeTrue();
    }

    [Fact]
    public async Task A_doorbell_rung_by_this_node_does_not_signal_the_waiter()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var captured = new TaskCompletionSource<Action<RedisChannel, RedisValue>>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(ci => captured.TrySetResult(ci.Arg<Action<RedisChannel, RedisValue>>()!));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        var capturedHandler = await captured.Task.WaitAsync(token);
        // The subscribe itself signals once; drain that before ringing.
        await waiter.WaitAsync(token);

        var waitTask = waiter.WaitAsync(token);
        capturedHandler(channel, "self");
        waitTask.IsCompleted.Should().BeFalse( "this node's own entries are never dispatched, so its own ring is not worth a read");

        capturedHandler(channel, "other");
        await waitTask.WaitAsync(token);
    }

    [Fact]
    public async Task Subscribe_failure_is_retried_on_timer()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var calls = 0;
        var twoCalls = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n >= 2)
                {
                    twoCalls.TrySetResult(true);
                }
                if (n == 1)
                {
                    throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "boom");
                }
            });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 50.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        _clock.Advance(50.Milliseconds());
        await twoCalls.Task.WaitAsync(token);

        Volatile.Read(ref calls).Should().BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task A_disposed_connector_ends_the_subscribe_retries()
    {
        var token = TestContext.Current.CancellationToken;
        var redis = _fixture.Freeze<IRedisConnector>();
        var calls = 0;
        var firstCall = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        redis.ConnectAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            Interlocked.Increment(ref calls);
            firstCall.TrySetResult(true);
            return ValueTask.FromException(new ObjectDisposedException(nameof(IRedisConnector)));
        });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(RedisChannel.Literal("notify:test"), redis, _fixture.Create<ILogger>(), waiter, 20.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        await firstCall.Task.WaitAsync(token);
        _clock.Advance(200.Milliseconds());
        var settled = Volatile.Read(ref calls);
        _clock.Advance(300.Milliseconds());

        settled.Should().Be(1);
        Volatile.Read(ref calls).Should().Be(settled, "a connector that is gone for good is not tried again");
    }

    [Fact]
    public void A_stale_subscribe_tick_does_not_reconnect_a_disposed_connector()
    {
        var redis = _fixture.Freeze<IRedisConnector>();
        var calls = 0;
        redis.ConnectAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.FromException(new ObjectDisposedException(nameof(IRedisConnector)));
        });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(RedisChannel.Literal("notify:test"), redis, _fixture.Create<ILogger>(), waiter, 1.Hours(), 1.Hours(), "self", clock: _clock);
        var subscribe = typeof(RedisStreamNotifyChannel).GetMethod("Subscribe", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

        // The failed connect completes synchronously, so the first tick is done when Invoke returns.
        subscribe.Invoke(sut, [null]);
        subscribe.Invoke(sut, [null]);

        Volatile.Read(ref calls).Should().Be(1, "a tick queued before the connector was seen gone must not connect again");
    }

    [Fact]
    public async Task A_tick_past_the_entry_guard_when_the_connector_goes_gone_does_not_connect()
    {
        var token = TestContext.Current.CancellationToken;
        var redis = _fixture.Freeze<IRedisConnector>();
        var calls = 0;
        redis.ConnectAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            Interlocked.Increment(ref calls);
            return ValueTask.FromException(new ObjectDisposedException(nameof(IRedisConnector)));
        });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(RedisChannel.Literal("notify:test"), redis, _fixture.Create<ILogger>(), waiter, 1.Hours(), 1.Hours(), "self", clock: _clock);
        var subscribe = typeof(RedisStreamNotifyChannel).GetMethod("Subscribe", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var entered = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        sut.AfterEntryGuardForTests = () =>
        {
            sut.AfterEntryGuardForTests = null;
            entered.Set();
            gate.Wait(token);
        };

        var tickB = Task.Run(() => subscribe.Invoke(sut, [null]), token);
        entered.Wait(token);
        // Tick A runs the disposed-connector path to the end while B holds the stale view of the flags.
        subscribe.Invoke(sut, [null]);
        gate.Set();
        await tickB.WaitAsync(token);

        Volatile.Read(ref calls).Should().Be(1, "the re-check after the interlock stops a tick that passed the guard before the flag was set");
    }

    [Fact]
    public async Task A_reconnect_rearms_the_timer_after_the_subscribe_step_hit_a_retired_multiplexer()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var attempts = 0;
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()).Returns(_ =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                first.TrySetResult();
                return Task.FromException(new ObjectDisposedException(nameof(IConnectionMultiplexer)));
            }
            second.TrySetResult();
            return Task.CompletedTask;
        });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 1.Hours(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        await first.Task.WaitAsync(token);
        redis.OnReconnected += Raise.Event();
        _clock.Advance(10.Milliseconds());

        await second.Task.WaitAsync(token);
        second.Task.IsCompletedSuccessfully.Should().BeTrue();
    }

    [Fact]
    public void A_retired_multiplexer_failing_the_subscribe_step_does_not_end_the_resubscribes()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var attempts = 0;
        subscriber.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()).Returns(_ =>
            Interlocked.Increment(ref attempts) == 1
                ? Task.FromException(new ObjectDisposedException(nameof(IConnectionMultiplexer)))
                : Task.CompletedTask);

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 1.Hours(), 1.Hours(), "self", clock: _clock);
        var flags = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
        var subscribe = typeof(RedisStreamNotifyChannel).GetMethod("Subscribe", flags)!;

        subscribe.Invoke(sut, [null]);
        redis.OnReconnected += Raise.Event();
        subscribe.Invoke(sut, [null]);

        Volatile.Read(ref attempts).Should().Be(2, "an ObjectDisposedException past the connect is not the connector being gone");
    }

    [Fact]
    public async Task A_transient_connect_failure_is_retried_while_alive()
    {
        var token = TestContext.Current.CancellationToken;
        var redis = _fixture.Freeze<IRedisConnector>();
        var calls = 0;
        var threeCalls = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        redis.ConnectAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            if (Interlocked.Increment(ref calls) >= 3)
            {
                threeCalls.TrySetResult(true);
            }
            return ValueTask.FromException(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "down"));
        });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(RedisChannel.Literal("notify:test"), redis, _fixture.Create<ILogger>(), waiter, 20.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        _clock.Advance(20.Milliseconds());
        _clock.Advance(20.Milliseconds());
        await threeCalls.Task.WaitAsync(token);

        Volatile.Read(ref calls).Should().BeGreaterThanOrEqualTo(3, "a transient failure is retried while the channel is alive");
    }

    [Fact]
    public async Task Dispose_unsubscribes()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ => subscribed.TrySetResult(true));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribed.Task.WaitAsync(token);

        sut.Dispose();

#pragma warning disable S6966 // The code under test calls the sync Unsubscribe, so that is what is verified.
        subscriber.Received().Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
#pragma warning restore S6966
    }

    [Fact]
    public async Task Dispose_does_not_dispose_externally_owned_waiter()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ => subscribed.TrySetResult(true));

        using var waiter = new SignalingFetchWaiter(50.Milliseconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribed.Task.WaitAsync(token);

        sut.Dispose();

        var wait = waiter.WaitAsync(token);
        _clock.Advance(50.Milliseconds());
        Func<Task> act = () => wait;
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task OnReconnected_reschedules_subscribe()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var calls = 0;
        var firstCall = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondCall = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n == 1)
                {
                    firstCall.TrySetResult(true);
                }

                if (n >= 2)
                {
                    secondCall.TrySetResult(true);
                }
            });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 60.Seconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await firstCall.Task.WaitAsync(token);

        redis.OnReconnected += Raise.Event();
        _clock.Advance(10.Milliseconds());

        _clock.Advance(10.Milliseconds());
        await secondCall.Task.WaitAsync(token);
        Volatile.Read(ref calls).Should().BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task Reconnect_during_a_subscribe_is_not_lost_with_the_timer()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var calls = 0;
        var secondCall = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n == 1)
                {
                    // Mid-attempt, before it disables its own timer: this subscribe is against the old connection.
                    redis.OnReconnected += Raise.Event();
        _clock.Advance(10.Milliseconds());
                }
                if (n >= 2)
                {
                    secondCall.TrySetResult(true);
                }
            });

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 60.Seconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        _clock.Advance(10.Milliseconds());
        await secondCall.Task.WaitAsync(token);
        Volatile.Read(ref calls).Should().BeGreaterThanOrEqualTo(2);
    }

    [Fact]
    public async Task Dispose_is_idempotent()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ => subscribed.TrySetResult(true));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribed.Task.WaitAsync(token);

        sut.Dispose();
        Action act = () => sut.Dispose();

        act.Should().NotThrow();
#pragma warning disable S6966 // The code under test calls the sync Unsubscribe, so that is what is verified.
        subscriber.Received(1).Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
#pragma warning restore S6966
    }

    [Fact]
    public async Task Dispose_swallows_unsubscribe_errors()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ => subscribed.TrySetResult(true));
        subscriber.When(s => s.Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>()))
            .Do(_ => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribed.Task.WaitAsync(token);

        Action act = () => sut.Dispose();

        act.Should().NotThrow();
    }

    [Fact]
    public async Task OnReconnected_is_noop_after_dispose()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ => subscribed.TrySetResult(true));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await subscribed.Task.WaitAsync(token);
        sut.Dispose();

        Action act = () => redis.OnReconnected += Raise.Event();

        act.Should().NotThrow();
    }

    [Fact]
    public async Task Resubscribe_swallows_previous_unsubscribe_failure_and_resubscribes()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);

        var subscribeCalls = 0;
        var firstSubscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondSubscribed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                var n = Interlocked.Increment(ref subscribeCalls);
                if (n == 1)
                {
                    firstSubscribed.TrySetResult(true);
                }

                if (n >= 2)
                {
                    secondSubscribed.TrySetResult(true);
                }
            });
        subscriber.When(s => s.Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>()))
            .Do(_ => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "stale"));

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 60.Seconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await firstSubscribed.Task.WaitAsync(token);

        redis.OnReconnected += Raise.Event();
        _clock.Advance(10.Milliseconds());

        await secondSubscribed.Task.WaitAsync(token);
        Volatile.Read(ref subscribeCalls).Should().BeGreaterThanOrEqualTo(2);
    }

    [Theory]
    [InlineData("NOPERM No permissions to access a channel")]
    [InlineData("ERR unknown command 'SUBSCRIBE'")]
    public void A_subscription_the_server_refuses_is_warned_about_once_and_not_tried_again(string error)
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var calls = 0;
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                Interlocked.Increment(ref calls);
                throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, error);
            });
        var logger = new RecordingLogger();

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, logger, waiter, 50.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        logger.Records.Any(r => r.Message.Contains("polls only")).Should().BeTrue();
        redis.OnReconnected += Raise.Event();
        _clock.Advance(10.Milliseconds());
        _clock.Advance(300.Milliseconds());

        Volatile.Read(ref calls).Should().Be(1, "the server will refuse it again; this topic polls");
        logger.Records.Should().ContainSingle(r => r.Level == LogLevel.Warning && r.Message.Contains("polls only"));
        logger.Records.Should().NotContain(r => r.Level == LogLevel.Error);
    }

    [Fact]
    public void The_constructor_does_not_touch_the_connection()
    {
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, null, 60.Seconds(), "self", clock: _clock);

        _ = redis.DidNotReceive().Subscriber;
        _ = redis.DidNotReceive().ConnectAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task A_connection_that_is_not_up_yet_is_awaited_and_tried_again_rather_than_failing_the_topic()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var connects = 0;
        // The first attempt's connect fails; the retry's finds the connection up.
        redis.ConnectAsync(Arg.Any<CancellationToken>()).Returns(_ => Interlocked.Increment(ref connects) == 1
            ? ValueTask.FromException(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "It was not possible to connect"))
            : ValueTask.CompletedTask);
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => subscribed.TrySetResult());

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 50.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());

        _clock.Advance(50.Milliseconds());
        await subscribed.Task.WaitAsync(token);
        Volatile.Read(ref connects).Should().BeGreaterThan(1, "the retry found the connection up and subscribed");
        _ = multiplexer.DidNotReceive().TimeoutMilliseconds;
    }

    [Fact]
    public async Task A_subscription_landing_after_dispose_gave_up_waiting_for_it_is_still_unsubscribed()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()).Returns(_ =>
        {
            started.TrySetResult();
            return pending.Task;
        });

        var unsubscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(x => x.Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>())).Do(_ => unsubscribed.TrySetResult());
        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        var sut = new RedisStreamNotifyChannel(channel, redis, _fixture.Create<ILogger>(), waiter, 60.Seconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        await started.Task.WaitAsync(token);

        var timerCount = _clock.TimersCreated;
        var disposing = Task.Run(sut.Dispose, token);
        await _clock.WaitForTimersAsync(timerCount + 1);
        _clock.Advance(5.Seconds());
        await disposing;
        pending.SetResult();

        await unsubscribed.Task.WaitAsync(token);

#pragma warning disable S6966 // The code under test calls the sync Unsubscribe, so that is what is verified.
        subscriber.Received(1).Unsubscribe(channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
#pragma warning restore S6966
    }

    [Fact]
    public async Task A_transient_subscribe_failure_is_warned_about_once_and_retried_quietly()
    {
        var token = TestContext.Current.CancellationToken;
        var channel = RedisChannel.Literal("notify:test");
        var redis = _fixture.Freeze<IRedisConnector>();
        var subscriber = _fixture.Freeze<ISubscriber>();
        var multiplexer = _fixture.Freeze<IConnectionMultiplexer>();
        multiplexer.TimeoutMilliseconds.Returns(5000);
        subscriber.Multiplexer.Returns(multiplexer);
        redis.Subscriber.Returns(subscriber);
        var calls = 0;
        var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.When(s => s.SubscribeAsync(channel, Arg.Any<Action<RedisChannel, RedisValue>>()))
            .Do(_ =>
            {
                if (Interlocked.Increment(ref calls) <= 2)
                {
                    throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
                }

                subscribed.TrySetResult();
            });
        var logger = new RecordingLogger();

        using var waiter = new SignalingFetchWaiter(5.Seconds(), timeProvider: _clock);
        using var sut = new RedisStreamNotifyChannel(channel, redis, logger, waiter, 50.Milliseconds(), 10.Milliseconds(), "self", clock: _clock);
        _clock.Advance(10.Milliseconds());
        _clock.Advance(50.Milliseconds());
        _clock.Advance(50.Milliseconds());
        await subscribed.Task.WaitAsync(token);

        logger.Records.Where(r => r.Message.Contains("subscribe error")).Select(r => r.Level).Should().Equal(LogLevel.Warning, LogLevel.Debug);
        logger.Records.Should().NotContain(r => r.Level == LogLevel.Error);
    }

    [Fact]
    public async Task Until_the_subscription_is_up_the_poll_interval_applies()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), dueTime: 1.Hours());

        (await rig.PollsAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task Once_subscribed_the_notified_interval_applies()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());

        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_failed_connection_ends_the_long_wait_in_progress_and_the_poll_interval_applies()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        await rig.DrainAsync();
        var wait = rig.Waiter.WaitAsync(CancellationToken.None);
        rig.Clock!.Advance(1.Seconds());
        wait.IsCompleted.Should().BeFalse();

        rig.Redis.OnConnectionFailed += Raise.Event();

        await wait.WaitAsync(TestContext.Current.CancellationToken);
        (await rig.PollsAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_restored_connection_with_the_subscription_up_gets_the_notified_interval_again()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        rig.Redis.OnConnectionFailed += Raise.Event();
        (await rig.PollsAsync()).Should().BeTrue();
        rig.Subscriber.IsConnected(rig.Channel).Returns(true);

        rig.Redis.OnConnectionRestored += Raise.Event();

        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task Only_the_restore_of_the_subscription_connection_that_failed_gets_the_notified_interval_again()
    {
        var first = new IPEndPoint(IPAddress.Loopback, 7000);
        var second = new IPEndPoint(IPAddress.Loopback, 7001);
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        RaiseConnectionEvent(rig.Redis, failed: true, first, ConnectionType.Subscription);
        (await rig.PollsAsync()).Should().BeTrue();

        RaiseConnectionEvent(rig.Redis, failed: false, first, ConnectionType.Interactive);
        (await rig.PollsAsync()).Should().BeTrue("a command connection coming back says nothing about the subscription");
        RaiseConnectionEvent(rig.Redis, failed: false, second, ConnectionType.Subscription);
        (await rig.PollsAsync()).Should().BeTrue("another endpoint's subscription coming back says nothing about this one");

        RaiseConnectionEvent(rig.Redis, failed: false, first, ConnectionType.Subscription);
        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_restore_that_makes_the_doorbell_live_again_wakes_the_reader_at_once()
    {
        var endPoint = new IPEndPoint(IPAddress.Loopback, 7000);
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        RaiseConnectionEvent(rig.Redis, failed: true, endPoint, ConnectionType.Subscription);
        await rig.DrainAsync();

        RaiseConnectionEvent(rig.Redis, failed: false, endPoint, ConnectionType.Subscription);

        await rig.Waiter.WaitAsync(TestContext.Current.CancellationToken);
    }

    [Fact]
    public async Task A_subscription_failure_before_a_reconnect_does_not_outlive_the_resubscribe()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        RaiseConnectionEvent(rig.Redis, failed: true, new IPEndPoint(IPAddress.Loopback, 7000), ConnectionType.Subscription);

        rig.Redis.OnReconnected += Raise.Event();

        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_failure_the_retired_connection_reports_during_the_resubscribe_does_not_keep_the_doorbell_down()
    {
        var retired = Substitute.For<IConnectionMultiplexer>();
        retired.TimeoutMilliseconds.Returns(5000);
        LiveRig? rig = null;
        var reconnecting = 0;
        var resubscribes = 0;
        using var created = rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () =>
        {
            // Every subscribe from the reconnect on, not a call count: a timer tick can add a subscribe before it.
            if (Volatile.Read(ref reconnecting) == 1)
            {
                Interlocked.Increment(ref resubscribes);
                RaiseConnectionEvent(rig!.Redis, failed: true, new IPEndPoint(IPAddress.Loopback, 7000), ConnectionType.Subscription, retired);
            }
            return Task.CompletedTask;
        });
        created.Subscriber.Multiplexer.Returns(retired);
        created.Subscribe();
        created.SubscriptionFinished();
        (await created.WaitsLongAsync()).Should().BeTrue();
        var current = Substitute.For<IConnectionMultiplexer>();
        current.TimeoutMilliseconds.Returns(5000);
        created.Subscriber.Multiplexer.Returns(current);

        Volatile.Write(ref reconnecting, 1);
        created.Redis.OnReconnected += Raise.Event();

        created.Subscribe();
        created.SubscriptionFinished();
        (Volatile.Read(ref resubscribes) >= 1 && await created.WaitsLongAsync()).Should().BeTrue("the retired connection never reports its restore");
    }

    [Fact]
    public async Task A_subscribe_on_the_new_connection_before_the_reconnect_event_still_counts_its_failures()
    {
        var current = Substitute.For<IConnectionMultiplexer>();
        current.TimeoutMilliseconds.Returns(5000);
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscriber.Multiplexer.Returns(current);
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
        rig.Redis.OnReconnected += Raise.Event();
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();

        RaiseConnectionEvent(rig.Redis, failed: true, new IPEndPoint(IPAddress.Loopback, 7000), ConnectionType.Subscription, current);

        (await rig.PollsAsync()).Should().BeTrue("the connector swapped to this connection before the event, so it is the current one");
    }

    [Fact]
    public async Task A_failed_command_connection_keeps_the_notified_interval()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();

        RaiseConnectionEvent(rig.Redis, failed: true, new IPEndPoint(IPAddress.Loopback, 7000), ConnectionType.Interactive);

        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_subscription_failure_that_lands_while_the_subscribe_completes_keeps_the_poll_interval()
    {
        LiveRig? rig = null;
        var failed = 0;
        var logger = new RecordingLogger();
        using var created = rig = new LiveRig(_fixture, clock: NewClock(), logger: logger, subscribe: () =>
        {
            if (Interlocked.Exchange(ref failed, 1) == 0)
            {
                RaiseConnectionEvent(rig!.Redis, failed: true, new IPEndPoint(IPAddress.Loopback, 7000), ConnectionType.Subscription);
                return Task.CompletedTask;
            }

            // The subscription connection is still down: a timer tick queued before the subscribe answered retries, and fails.
            throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
        });
        created.Subscribe();
        created.SubscriptionFinished();
        logger.Records.Any(r => r.Message.StartsWith("Stream notify subscribed", StringComparison.Ordinal)).Should().BeTrue();

        (await created.PollsAsync()).Should().BeTrue("the subscription went down after the subscribe answered");
    }

    [Fact]
    public async Task A_forced_reconnect_keeps_the_poll_interval_until_the_subscription_is_taken_again()
    {
        var resubscribe = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => Interlocked.Increment(ref calls) == 1 ? Task.CompletedTask : resubscribe.Task);
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();

        rig.Redis.OnReconnected += Raise.Event();

        rig.Subscribe();
        (await rig.PollsAsync()).Should().BeTrue();
        resubscribe.SetResult();
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_forced_reconnect_ends_the_notified_interval_before_the_resubscribe_is_due()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), dueTime: 1500.Milliseconds());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();

        rig.Redis.OnReconnected += Raise.Event();

        (await rig.PollsAsync()).Should().BeTrue("the subscription went with the old connection, and the new one is not taken for another 1.5 s");
    }

    [Fact]
    public async Task A_reconnect_racing_the_end_of_a_subscribe_never_leaves_that_subscription_live()
    {
        var notifyLive = typeof(SignalingFetchWaiter).GetField("_notifyLive", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        var subscribing = typeof(RedisStreamNotifyChannel).GetField("_subscribing", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        for (var i = 0; i < 200; i++)
        {
            var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var never = new TaskCompletionSource();
            var calls = 0;
            using var rig = new LiveRig(_fixture, dueTime: 10.Milliseconds(), subscribe: () =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    firstStarted.TrySetResult();
                    return first.Task;
                }

                return never.Task;
            });
            rig.Subscribe();
            await firstStarted.Task.WaitAsync(TestContext.Current.CancellationToken);
            using var start = new Barrier(2);

            await Task.WhenAll(
                Task.Run(() => { start.SignalAndWait(); first.SetResult(); }, TestContext.Current.CancellationToken),
                Task.Run(() => { start.SignalAndWait(); rig.Redis.OnReconnected += Raise.Event(); }, TestContext.Current.CancellationToken));
            rig.SubscriptionFinished();
            rig.Subscribe();
            (Volatile.Read(ref calls) >= 2 && (int)subscribing.GetValue(rig.Bell)! == 1).Should().BeTrue();

            ((bool)notifyLive.GetValue(rig.Waiter)!).Should().BeFalse($"iteration {i}: the reconnect dropped the subscription, and its retry has not completed");
            never.SetException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "done"));
            rig.SubscriptionFinished();
        }
    }

    [Fact]
    public async Task A_reconnect_during_a_subscribe_does_not_make_that_subscription_live()
    {
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource();
        var calls = 0;
        using var rig = new LiveRig(_fixture, clock: NewClock(), dueTime: 1500.Milliseconds(), subscribe: () =>
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                firstStarted.TrySetResult();
                return first.Task;
            }

            return never.Task;
        });
        rig.Subscribe();
        await firstStarted.Task.WaitAsync(TestContext.Current.CancellationToken);

        rig.Redis.OnReconnected += Raise.Event();
        first.SetResult();
        rig.SubscriptionFinished();

        (await rig.PollsAsync()).Should().BeTrue("it may sit on the connection the reconnect replaced, so the retry decides");
    }

    [Fact]
    public async Task A_subscription_the_server_refuses_never_gets_the_notified_interval()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to access a channel"));
        rig.Clock.Advance(300.Milliseconds());

        (await rig.PollsAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task A_failed_subscribe_keeps_the_poll_interval()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "boom"));
        rig.Clock.Advance(300.Milliseconds());

        (await rig.PollsAsync()).Should().BeTrue();
    }

    [Fact]
    public async Task Disposing_the_channel_ends_the_notified_interval()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        (await rig.WaitsLongAsync()).Should().BeTrue();

        rig.Bell.Dispose();

        (await rig.PollsAsync()).Should().BeTrue();
    }

    [Fact]
    public void Refusals_that_come_while_a_resubscribe_is_due_do_not_push_the_timer_out()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();

        rig.Bell.Resubscribe();
        rig.Clock.Advance(5.Milliseconds());
        rig.Bell.Resubscribe();
        rig.Clock.Advance(5.Milliseconds());
        rig.SubscriptionFinished();

        SubscribeCalls(rig).Should().Be(2);
    }

    [Fact]
    public void Refusals_that_keep_coming_subscribe_a_bounded_number_of_times()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();

        for (var i = 0; i < 1200; i++)
        {
            rig.Bell.Resubscribe();
            rig.Clock.Advance(90.Milliseconds());
            rig.Subscribe();
            rig.SubscriptionFinished();
        }

        SubscribeCalls(rig).Should().BeInRange(7, 9, "moves 1, 2, 4 ... 32 s apart, then a minute: 7 in 2 minutes of rings, plus the first subscribe");
    }

    [Fact]
    public void A_move_the_backoff_holds_back_runs_when_the_gap_ends_without_another_refusal()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();

        rig.Bell.Resubscribe();
        rig.Subscribe();
        var held = SubscribeCalls(rig);
        rig.Clock.Advance(1.Seconds());
        rig.SubscriptionFinished();

        held.Should().Be(2, "the second refusal came inside the gap");
        SubscribeCalls(rig).Should().Be(3);
    }

    [Fact]
    public void A_refusal_during_a_subscribe_in_flight_keeps_the_backoff_deadline()
    {
        TaskCompletionSource? pending = null;
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => pending?.Task ?? Task.CompletedTask);
        rig.Subscribe();
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        rig.Subscribe();

        rig.Bell.Resubscribe();
        pending.SetResult();
        rig.SubscriptionFinished();
        pending = null;
        var afterFirstMove = SubscribeCalls(rig);
        rig.Clock.Advance(100.Milliseconds());
        rig.SubscriptionFinished();
        var early = SubscribeCalls(rig);
        rig.Clock.Advance(1.Seconds());
        rig.SubscriptionFinished();

        early.Should().Be(afterFirstMove, "the second refusal came inside the gap, so its move waits for the gap to end");
        SubscribeCalls(rig).Should().Be(afterFirstMove + 1);
    }

    [Fact]
    public void A_timer_callback_already_running_does_not_take_a_held_move_before_its_deadline()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();
        var afterFirstMove = SubscribeCalls(rig);

        rig.Bell.AfterEntryGuardForTests = () =>
        {
            rig.Bell.AfterEntryGuardForTests = null;
            rig.Bell.Resubscribe();
        };
        typeof(RedisStreamNotifyChannel).GetMethod("Subscribe", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(rig.Bell, [null]);
        var early = SubscribeCalls(rig);
        rig.Clock.Advance(1.Seconds());
        rig.SubscriptionFinished();

        early.Should().Be(afterFirstMove, "the refusal came inside the gap, so its move waits for the deadline");
        SubscribeCalls(rig).Should().Be(afterFirstMove + 1);
    }

    [Fact]
    public void A_refusal_during_a_channel_move_s_unsubscribe_does_not_hold_the_new_subscription_back()
    {
        var literal = RedisChannel.Literal("notify:1");
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();
        var refused = false;
        rig.Subscriber.When(s => s.Unsubscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>())).Do(_ =>
        {
            if (!refused)
            {
                refused = true;
                rig.Bell.Resubscribe();
            }
        });

        rig.Bell.UseChannel(literal);
        rig.Subscribe();
        rig.SubscriptionFinished();

        refused.Should().BeTrue();
        rig.Subscriber.Received(1).SubscribeAsync(literal, Arg.Any<Action<RedisChannel, RedisValue>>());
    }

    [Fact]
    public void A_zero_due_time_still_backs_off_repeated_refusals()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), dueTime: TimeSpan.Zero);
        rig.Clock.Advance(1.Milliseconds());
        rig.SubscriptionFinished();
        var first = SubscribeCalls(rig);

        for (var i = 0; i < 50; i++)
        {
            rig.Bell.Resubscribe();
            rig.Clock.Advance(1.Milliseconds());
            rig.SubscriptionFinished();
        }

        SubscribeCalls(rig).Should().Be(first + 1, "the gap is at least a second, whatever the due time");
    }

    [Fact]
    public void A_refusal_after_a_quiet_spell_moves_the_subscription_without_the_earlier_backoff()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        foreach (var gap in new[] { 0, 10, 20, 40 })
        {
            rig.Clock.Advance(gap.Milliseconds());
            rig.Bell.Resubscribe();
            rig.Subscribe();
            rig.SubscriptionFinished();
        }

        rig.Clock.Advance(10.Minutes());
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();
        var before = SubscribeCalls(rig);
        rig.Bell.Resubscribe();
        rig.Clock.Advance(1.Seconds());
        rig.SubscriptionFinished();

        SubscribeCalls(rig).Should().Be(before + 1, "after the quiet spell the gap is back to a second");
    }

    [Fact]
    public void A_resubscribe_leaves_the_channel_to_the_subscribe_and_takes_the_one_in_force_then()
    {
        var literal = RedisChannel.Literal("notify:1");
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();

        rig.Bell.UseChannel(literal);
        rig.Bell.Resubscribe();
        rig.Subscriber.ClearReceivedCalls();
        rig.Subscribe();
        rig.SubscriptionFinished();

        rig.Subscriber.Received(1).SubscribeAsync(literal, Arg.Any<Action<RedisChannel, RedisValue>>());
        rig.Subscriber.DidNotReceive().SubscribeAsync(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>());
    }

    [Fact]
    public void A_first_refusal_lets_go_of_the_subscription_at_once()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();

        rig.Bell.Resubscribe();

        rig.Subscriber.Received(1).Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
        SubscribeCalls(rig).Should().Be(1, "the new subscription waits for the due time");
        rig.Subscribe();
        rig.SubscriptionFinished();
        SubscribeCalls(rig).Should().Be(2);
        rig.Subscriber.Received(1).Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
    }

    [Fact]
    public void A_refusal_held_by_the_backoff_lets_go_at_once_and_subscribes_when_its_move_runs()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        rig.Subscriber.ClearReceivedCalls();

        rig.Bell.Resubscribe();

        rig.Subscriber.Received(1).Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
        rig.Clock.Advance(900.Milliseconds());
        rig.SubscriptionFinished();
        SubscribeCalls(rig).Should().Be(0, "the backoff holds the move");
        rig.Clock.Advance(100.Milliseconds());
        rig.SubscriptionFinished();
        SubscribeCalls(rig).Should().Be(1);
        rig.Subscriber.Received(1).Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), CommandFlags.FireAndForget);
    }

    [Fact]
    public void Two_doorbells_on_one_channel_that_are_refused_together_leave_it_without_a_handler()
    {
        var handlers = 0;
        var log = new List<string>();
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscriber.When(s => s.SubscribeAsync(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => log.Add($"subscribed, {++handlers} held"));
        rig.Subscriber.When(s => s.Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>())).Do(_ => log.Add($"let go, {--handlers} held"));
        using var waiter = new SignalingFetchWaiter(50.Milliseconds(), 30.Seconds(), rig.Clock);
        using var other = new RedisStreamNotifyChannel(rig.Channel, rig.Redis, _fixture.Create<ILogger>(), waiter, 50.Milliseconds(), rig.DueTime, "other", clock: rig.Clock);
        rig.Subscribe();
        rig.SubscriptionFinished();
        handlers.Should().Be(2);
        log.Clear();

        rig.Bell.Resubscribe();
        other.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();

        log.Should().Equal("let go, 1 held", "let go, 0 held", "subscribed, 1 held", "subscribed, 2 held");
    }

    [Fact]
    public void A_doorbell_that_waits_out_its_backoff_does_not_hold_the_channel_another_one_moves()
    {
        var handlers = 0;
        var log = new List<string>();
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscriber.When(s => s.SubscribeAsync(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => log.Add($"subscribed, {++handlers} held"));
        rig.Subscriber.When(s => s.Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>())).Do(_ => log.Add($"let go, {--handlers} held"));
        using var waiter = new SignalingFetchWaiter(50.Milliseconds(), 30.Seconds(), rig.Clock);
        using var other = new RedisStreamNotifyChannel(rig.Channel, rig.Redis, _fixture.Create<ILogger>(), waiter, 50.Milliseconds(), rig.DueTime, "other", clock: rig.Clock);
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        handlers.Should().Be(2);
        log.Clear();

        rig.Bell.Resubscribe();
        other.Resubscribe();
        rig.Subscribe();

        log.Should().Equal("let go, 1 held", "let go, 0 held", "subscribed, 1 held");
    }

    [Fact]
    public void A_timer_callback_that_runs_before_the_release_still_lets_the_subscription_move()
    {
        var handlers = 0;
        var lowest = int.MaxValue;
        var armed = false;
        TaskCompletionSource? pending = null;
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => pending?.Task ?? Task.CompletedTask);
        rig.Subscriber.When(s => s.SubscribeAsync(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>())).Do(_ => handlers++);
        rig.Subscriber.When(s => s.Unsubscribe(rig.Channel, Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>())).Do(_ =>
        {
            if (armed)
            {
                armed = false;
                pending = new TaskCompletionSource();
                RunTimerCallback(rig);
            }

            lowest = Math.Min(lowest, --handlers);
        });
        rig.Subscribe();
        rig.SubscriptionFinished();
        handlers.Should().Be(1);
        armed = true;

        rig.Bell.Resubscribe();
        armed.Should().BeFalse("the timer callback ran inside the release");
        pending!.SetResult();
        rig.SubscriptionFinished();
        pending = null;
        rig.Subscribe();
        rig.SubscriptionFinished();

        lowest.Should().Be(0, "the subscription moves only once no handler holds it");
        handlers.Should().Be(1);
    }

    [Fact]
    public void A_subscribe_that_throws_unregisters_its_handler()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "boom"));

        rig.Subscribe();
        rig.SubscriptionFinished();

        var handler = rig.Subscriber.ReceivedCalls().Single(c => c.GetMethodInfo().Name == nameof(ISubscriber.SubscribeAsync)).GetArguments()[1];
        rig.Subscriber.Received(1).UnsubscribeAsync(rig.Channel, (Action<RedisChannel, RedisValue>)handler!, CommandFlags.FireAndForget);
    }

    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 0)]
    public void A_subscription_still_on_a_replica_after_the_move_is_warned_about_once(bool onReplica, int warnings)
    {
        var logger = new RecordingLogger();
        using var rig = new LiveRig(_fixture, clock: NewClock(), logger: logger);
        var endpoint = new IPEndPoint(IPAddress.Loopback, 6380);
        rig.Subscriber.SubscribedEndpoint(rig.Channel).Returns(endpoint);
        rig.Subscriber.Multiplexer.GetServer(endpoint).IsReplica.Returns(onReplica);
        rig.Subscribe();
        rig.SubscriptionFinished();

        foreach (var gap in new[] { 0, 1, 2 })
        {
            RunMove(rig, gap.Seconds());
        }

        SubscribeCalls(rig).Should().Be(4, "each of the three moves completed");
        PinWarnings(logger).Should().Be(warnings);
    }

    [Fact]
    public void A_refusal_during_a_subscribe_in_flight_does_not_warn_before_its_own_move_has_run()
    {
        var logger = new RecordingLogger();
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource? pending = first;
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => pending?.Task ?? Task.CompletedTask, logger: logger);
        var endpoint = new IPEndPoint(IPAddress.Loopback, 6380);
        var onReplica = true;
        rig.Subscriber.SubscribedEndpoint(rig.Channel).Returns(endpoint);
        rig.Subscriber.Multiplexer.GetServer(endpoint).IsReplica.Returns(_ => onReplica);
        rig.Subscribe();

        rig.Bell.Resubscribe();
        pending = null;
        first.SetResult();
        rig.SubscriptionFinished();
        var beforeTheMove = PinWarnings(logger);
        onReplica = false;
        rig.Subscribe();
        rig.SubscriptionFinished();
        var afterTheMove = PinWarnings(logger);
        rig.Clock.Advance(10.Minutes());
        onReplica = true;
        RunMove(rig, TimeSpan.Zero);

        beforeTheMove.Should().Be(0, "the move the refusal asked for has not run yet");
        afterTheMove.Should().Be(0, "the move left the replica");
        PinWarnings(logger).Should().Be(1, "a later move that stays on a replica is still reported");
    }

    [Fact]
    public void A_move_that_fails_is_checked_for_a_replica_when_its_retry_succeeds()
    {
        var logger = new RecordingLogger();
        var fail = false;
        using var rig = new LiveRig(_fixture, clock: NewClock(), subscribe: () => fail ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "boom") : Task.CompletedTask, logger: logger);
        var endpoint = new IPEndPoint(IPAddress.Loopback, 6380);
        rig.Subscriber.SubscribedEndpoint(rig.Channel).Returns(endpoint);
        rig.Subscriber.Multiplexer.GetServer(endpoint).IsReplica.Returns(true);
        rig.Subscribe();
        rig.SubscriptionFinished();

        fail = true;
        RunMove(rig, TimeSpan.Zero);
        var afterTheFailure = PinWarnings(logger);
        fail = false;
        rig.Clock.Advance(50.Milliseconds());
        rig.SubscriptionFinished();

        afterTheFailure.Should().Be(0);
        PinWarnings(logger).Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_held_move_that_arms_the_timer_late_does_not_push_out_a_prompt_request(bool reconnect)
    {
        var clock = new ArmHookClock(NewClock());
        using var rig = new LiveRig(_fixture, clock: clock.Inner, bellClock: clock);
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        var before = SubscribeCalls(rig);

        clock.BeforeNextLongArm(rig.DueTime, () => AskPromptly(rig, reconnect));
        rig.Bell.Resubscribe();
        rig.Subscribe();
        rig.SubscriptionFinished();

        clock.Hooked.Should().BeTrue();
        SubscribeCalls(rig).Should().Be(before + 1, "the prompt request is due now, not at the deadline of the held move");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_callback_that_returns_early_does_not_push_out_a_prompt_request(bool reconnect)
    {
        var clock = new ArmHookClock(NewClock());
        using var rig = new LiveRig(_fixture, clock: clock.Inner, bellClock: clock);
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        rig.Bell.Resubscribe();
        var before = SubscribeCalls(rig);

        clock.BeforeNextLongArm(rig.DueTime, () => AskPromptly(rig, reconnect));
        RunTimerCallback(rig);
        rig.Subscribe();
        rig.SubscriptionFinished();

        clock.Hooked.Should().BeTrue();
        SubscribeCalls(rig).Should().Be(before + 1, "the prompt request is due now, not at the deadline of the held move");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void The_end_of_a_subscribe_does_not_push_out_a_prompt_request(bool reconnect)
    {
        var clock = new ArmHookClock(NewClock());
        TaskCompletionSource? pending = null;
        using var rig = new LiveRig(_fixture, clock: clock.Inner, bellClock: clock, subscribe: () => pending?.Task ?? Task.CompletedTask);
        rig.Subscribe();
        rig.SubscriptionFinished();
        rig.Bell.Resubscribe();
        var move = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pending = move;
        rig.Subscribe();
        rig.Bell.Resubscribe();
        var before = SubscribeCalls(rig);

        pending = null;
        clock.BeforeNextLongArm(rig.DueTime, () => AskPromptly(rig, reconnect));
        move.SetResult();
        rig.SubscriptionFinished();
        rig.Subscribe();
        rig.SubscriptionFinished();

        clock.Hooked.Should().BeTrue();
        SubscribeCalls(rig).Should().Be(before + 1, "the prompt request is due now, not at the deadline of the held move");
    }

    [Fact]
    public void A_timer_that_fires_just_before_the_deadline_does_not_add_the_due_time_to_a_held_move()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock(), dueTime: 300.Milliseconds());
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        rig.Bell.Resubscribe();
        var before = SubscribeCalls(rig);

        rig.Clock.Advance(699.Milliseconds());
        RunTimerCallback(rig);
        var early = SubscribeCalls(rig);
        rig.Clock.Advance(1.Milliseconds());
        rig.SubscriptionFinished();

        early.Should().Be(before, "the deadline is a second after the move's request, 1 ms from here");
        SubscribeCalls(rig).Should().Be(before + 1);
    }

    [Fact]
    public void The_backoff_stops_growing_at_a_minute()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        foreach (var gap in new[] { 0, 1, 2, 4, 8, 16, 32 })
        {
            RunMove(rig, gap.Seconds());
        }

        var before = SubscribeCalls(rig);
        RunMove(rig, 1.Minutes());
        RunMove(rig, 1.Minutes());

        before.Should().Be(8, "the first subscribe and seven moves");
        SubscribeCalls(rig).Should().Be(before + 2);
    }

    [Fact]
    public void A_reconnect_takes_the_subscription_at_once_also_while_a_move_is_held()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);
        rig.Bell.Resubscribe();
        var before = SubscribeCalls(rig);

        rig.Redis.OnReconnected += Raise.Event();
        rig.Subscribe();
        rig.SubscriptionFinished();

        SubscribeCalls(rig).Should().Be(before + 1);
    }

    [Fact]
    public void A_resubscribe_ends_the_notified_interval_before_the_move_is_due()
    {
        using var rig = new LiveRig(_fixture, clock: NewClock());
        rig.Subscribe();
        rig.SubscriptionFinished();
        var live = rig.Waiter.NotifyLive;

        rig.Bell.Resubscribe();

        live.Should().BeTrue();
        rig.Waiter.NotifyLive.Should().BeFalse("a doorbell refused on the replica wakes nobody");
    }

    [Fact]
    public void A_subscribe_that_no_refusal_asked_for_is_not_checked_for_a_replica()
    {
        var logger = new RecordingLogger();
        using var rig = new LiveRig(_fixture, clock: NewClock(), logger: logger);
        var endpoint = new IPEndPoint(IPAddress.Loopback, 6380);
        var onReplica = false;
        rig.Subscriber.SubscribedEndpoint(rig.Channel).Returns(endpoint);
        rig.Subscriber.Multiplexer.GetServer(endpoint).IsReplica.Returns(_ => onReplica);
        rig.Subscribe();
        rig.SubscriptionFinished();
        RunMove(rig, TimeSpan.Zero);

        onReplica = true;
        rig.Redis.OnReconnected += Raise.Event();
        rig.Subscribe();
        rig.SubscriptionFinished();

        SubscribeCalls(rig).Should().Be(3);
        PinWarnings(logger).Should().Be(0, "a reconnect is not a move off a replica");
    }

    private static int PinWarnings(RecordingLogger logger) =>
        logger.Records.Count(r => r.Level == LogLevel.Warning && r.Message.Contains("still on a replica", StringComparison.Ordinal));

    /// <summary>One refusal and the move it asks for, which runs <paramref name="gap"/> after the request of the move before it.</summary>
    private static void RunMove(LiveRig rig, TimeSpan gap)
    {
        rig.Bell.Resubscribe();
        rig.Clock.Advance(gap + rig.DueTime);
        rig.SubscriptionFinished();
    }

    private static void AskPromptly(LiveRig rig, bool reconnect)
    {
        if (reconnect)
        {
            rig.Redis.OnReconnected += Raise.Event();
        }
        else
        {
            rig.Bell.UseChannel(RedisChannel.Literal("notify:1"));
        }
    }

    private static void RunTimerCallback(LiveRig rig) =>
        typeof(RedisStreamNotifyChannel).GetMethod("Subscribe", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(rig.Bell, [null]);

    private static int SubscribeCalls(LiveRig rig) =>
        rig.Subscriber.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ISubscriber.SubscribeAsync));

    private static void RaiseConnectionEvent(IRedisConnector redis, bool failed, EndPoint endPoint, ConnectionType connectionType, object? sender = null)
    {
        var args = (ConnectionFailedEventArgs)Activator.CreateInstance(
            typeof(ConnectionFailedEventArgs),
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic,
            null,
            [null, null, endPoint, connectionType, ConnectionFailureType.SocketFailure, null, null],
            null)!;
        if (failed)
        {
            redis.OnConnectionFailed += Raise.Event<EventHandler>(sender ?? redis, args);
        }
        else
        {
            redis.OnConnectionRestored += Raise.Event<EventHandler>(sender ?? redis, args);
        }
    }

    private static ManualTimeProvider NewClock() => new(DateTimeOffset.UnixEpoch);

    /// <summary>A waiter with a 50 ms poll interval and a 30 s notified one, so a probe tells which applies.</summary>
    private sealed class LiveRig : IDisposable
    {
        public LiveRig(IFixture fixture, TimeSpan? dueTime = null, Func<Task>? subscribe = null, ILogger? logger = null, TimeProvider? clock = null, TimeProvider? bellClock = null)
        {
            Channel = RedisChannel.Literal("notify:test");
            Redis = Substitute.For<IRedisConnector>();
            Subscriber = Substitute.For<ISubscriber>();
            var multiplexer = Substitute.For<IConnectionMultiplexer>();
            multiplexer.TimeoutMilliseconds.Returns(5000);
            Subscriber.Multiplexer.Returns(multiplexer);
            Redis.Subscriber.Returns(Subscriber);
            if (subscribe is not null)
            {
                Subscriber.SubscribeAsync(Channel, Arg.Any<Action<RedisChannel, RedisValue>>()).Returns(_ => subscribe());
            }

            Clock = clock as ManualTimeProvider ?? NewClock();
            DueTime = dueTime ?? 10.Milliseconds();
            Waiter = new SignalingFetchWaiter(50.Milliseconds(), 30.Seconds(), Clock);
            Bell = new RedisStreamNotifyChannel(Channel, Redis, logger ?? fixture.Create<ILogger>(), Waiter, 50.Milliseconds(), DueTime, "self", clock: bellClock ?? Clock);
        }

        public RedisChannel Channel { get; }

        public IRedisConnector Redis { get; }

        public ISubscriber Subscriber { get; }

        public SignalingFetchWaiter Waiter { get; }

        /// <summary>The manual clock the waiter runs on; the timing helpers need the rig built with one.</summary>
        public ManualTimeProvider Clock { get; }

        public TimeSpan DueTime { get; }

        public RedisStreamNotifyChannel Bell { get; }

        public void Subscribe()
        {
            Clock.Advance(DueTime);
        }

        public void SubscriptionFinished() =>
            ((ManualResetEventSlim)typeof(RedisStreamNotifyChannel).GetField("_subscribingDone", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(Bell)!).Wait(TestContext.Current.CancellationToken);

        /// <summary>Consumes a pending wake, if any, by running a 1 ms wait past its timeout.</summary>
        public async Task DrainAsync()
        {
            var drain = Waiter.WaitAsync(1.Milliseconds(), CancellationToken.None);
            Clock!.Advance(1.Milliseconds());
            await drain.WaitAsync(TestContext.Current.CancellationToken);
        }

        /// <summary>True when a wait is still pending after the clock moves past the poll interval but not the notified one, so the notified interval is in force; a pending wake is drained first. Only a starved test thread can make a poll look long, and a test that expects the poll interval asks <see cref="PollsAsync"/>.</summary>
        public async Task<bool> WaitsLongAsync()
        {
            await DrainAsync();
            var wait = Waiter.WaitAsync(CancellationToken.None);
            Clock!.Advance(1.Seconds());
            var long_ = !wait.IsCompleted && Waiter.NotifyLive;
            Waiter.Signal();
            await wait;
            return long_;
        }

        /// <summary>True when a wait ends once the clock moves past the poll interval but not the notified one, so the poll interval is in force; a pending wake is drained first.</summary>
        public async Task<bool> PollsAsync()
        {
            await DrainAsync();
            var wait = Waiter.WaitAsync(CancellationToken.None);
            Clock!.Advance(1.Seconds());
            await wait.WaitAsync(TestContext.Current.CancellationToken);
            return true;
        }

        public void Dispose()
        {
            Bell.Dispose();
            Waiter.Dispose();
        }
    }

    /// <summary>Runs an action right before a timer is armed, where a thread can lose the processor after it chose the delay.</summary>
    private sealed class ArmHookClock(ManualTimeProvider inner) : TimeProvider
    {
        private Action? _hook;
        private TimeSpan _longerThan;

        public ManualTimeProvider Inner => inner;

        public bool Hooked { get; private set; }

        public override long TimestampFrequency => inner.TimestampFrequency;

        public void BeforeNextLongArm(TimeSpan longerThan, Action hook)
        {
            _longerThan = longerThan;
            Volatile.Write(ref _hook, hook);
        }

        public override long GetTimestamp() => inner.GetTimestamp();

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new HookTimer(this, inner.CreateTimer(callback, state, dueTime, period));

        private void Arming(TimeSpan dueTime)
        {
            if (dueTime > _longerThan && Interlocked.Exchange(ref _hook, null) is { } hook)
            {
                Hooked = true;
                hook();
            }
        }

        private sealed class HookTimer(ArmHookClock owner, ITimer timer) : ITimer
        {
            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                owner.Arming(dueTime);
                return timer.Change(dueTime, period);
            }

            public void Dispose() => timer.Dispose();

            public ValueTask DisposeAsync() => timer.DisposeAsync();
        }
    }

    private sealed class RecordingLogger : ILogger
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<(LogLevel Level, string Message)> _records = new();

        public IReadOnlyList<(LogLevel Level, string Message)> Records => [.. _records];

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            _records.Enqueue((logLevel, formatter(state, exception)));

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
