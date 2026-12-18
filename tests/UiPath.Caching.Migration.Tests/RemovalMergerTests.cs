using System.Collections.Concurrent;
using System.Globalization;
using System.Threading.Channels;

namespace UiPath.Caching.Migration.Tests;

public sealed class RemovalMergerTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    private readonly Channel<Send> _sends = Channel.CreateUnbounded<Send>();
    private readonly RemovalMerger _sut;
    private int _bounded;

    public RemovalMergerTests()
    {
        _sut = new RemovalMerger(
            key => Record(new Send([key], merged: false)),
            keys => Record(new Send([.. keys], merged: true)),
            waiting =>
            {
                Interlocked.Increment(ref _bounded);
                return waiting;
            });
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>What a send does: by default it ends at once with true; <see cref="Held"/> keeps it in flight until the test ends it.</summary>
    private Func<Send, ValueTask<bool>> Behave { get; set; } = static _ => new ValueTask<bool>(true);

    [Fact]
    public void A_lone_key_is_published_on_its_caller_and_answered_at_once()
    {
        var (completed, result) = Outcome(_sut.PublishAsync("a"));

        completed.Should().BeTrue("a removal with nothing in flight is published inline, as it always was");
        result.Should().BeTrue();
        _sends.Reader.TryRead(out var send).Should().BeTrue("the publish ran before PublishAsync returned");
        send!.Keys.Should().Equal("a");
        send.Merged.Should().BeFalse("a lone key goes out as the lone event");
        _sut.IsIdle.Should().BeTrue("nothing was queued, so the merger is idle again");
        _sut.Waiting.Should().Be(0);
        _bounded.Should().Be(0, "only a caller that waits is bounded");
    }

    [Fact]
    public void A_lone_key_whose_publish_failed_is_answered_false_and_the_merger_is_idle()
    {
        Behave = static _ => new ValueTask<bool>(false);

        var (completed, result) = Outcome(_sut.PublishAsync("a"));

        (completed, result).Should().Be((true, false));
        _sut.IsIdle.Should().BeTrue();
    }

    [Fact]
    public void A_lone_key_that_ends_at_once_allocates_nothing_in_the_merger()
    {
        var sut = new RemovalMerger(static _ => new ValueTask<bool>(true), static _ => throw new InvalidOperationException("nothing merges"));
        for (var warm = 0; warm < 100; warm++)
        {
            Outcome(sut.PublishAsync("a"));
        }

        var before = GC.GetAllocatedBytesForCurrentThread();
        var answered = 0;
        for (var i = 0; i < 1000; i++)
        {
            answered += Outcome(sut.PublishAsync("a")).Result ? 1 : 0;
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        answered.Should().Be(1000);
        allocated.Should().Be(0, "a lone removal passes no thread-pool hop and allocates no entry, set or completion source");
    }

    [Fact]
    public async Task A_lone_key_whose_publish_ends_later_is_answered_when_its_own_publish_ends()
    {
        Behave = Held;

        var published = Publish("a");

        var send = await NextAsync();
        send.Keys.Should().Equal("a");
        published.IsCompleted.Should().BeFalse("the caller waits for its own publish");
        _sut.IsIdle.Should().BeFalse();
        send.Result.SetResult(true);

        (await published.WaitAsync(Ct)).Should().BeTrue();
        await IdleAsync();
    }

    [Fact]
    public async Task Keys_that_arrive_while_a_send_is_in_flight_go_out_together_in_the_next_send()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();

        var second = Publish("b");
        var third = Publish("c");
        _sut.Waiting.Should().Be(2);
        inFlight.Result.SetResult(true);
        var next = await NextAsync();

        (await first.WaitAsync(Ct)).Should().BeTrue();
        next.Keys.Should().BeEquivalentTo(["b", "c"]);
        next.Merged.Should().BeTrue();
        second.IsCompleted.Should().BeFalse("its entry is still being sent");
        third.IsCompleted.Should().BeFalse();
        next.Result.SetResult(true);
        (await second.WaitAsync(Ct)).Should().BeTrue();
        (await third.WaitAsync(Ct)).Should().BeTrue();
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("nothing else was sent");
    }

    [Fact]
    public async Task A_waiting_entry_of_one_key_goes_out_as_the_lone_event()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();
        var second = Publish("b");

        inFlight.Result.SetResult(true);
        var next = await NextAsync();
        next.Result.SetResult(true);

        next.Keys.Should().Equal("b");
        next.Merged.Should().BeFalse();
        (await Task.WhenAll(first, second).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task A_waiting_caller_is_bounded()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();

        var second = Publish("b");
        var shared = Publish("b");

        _bounded.Should().Be(2, "each caller that waits is handed to the bound, and the caller of the inline send is not");
        inFlight.Result.SetResult(true);
        (await NextAsync()).Result.SetResult(true);
        (await Task.WhenAll(first, second, shared).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task The_caller_of_the_inline_send_does_not_wait_for_the_entry_of_another_caller()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();
        var second = Publish("b");

        inFlight.Result.SetResult(true);

        (await first.WaitAsync(Ct)).Should().BeTrue("its own publish ended");
        var next = await NextAsync();
        next.Keys.Should().Equal("b");
        second.IsCompleted.Should().BeFalse("the send of the other caller's entry is still in flight");
        next.Result.SetResult(true);
        (await second.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task The_entries_are_sent_in_the_order_they_closed_and_the_open_one_last()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();

        // Each key fills the character bound by itself, so each takes an entry: the first two are full, the third is open.
        string[] keys = [Big(0), Big(1), Big(2)];
        var published = keys.Select(Publish).ToArray();
        inFlight.Result.SetResult(true);

        foreach (var key in keys)
        {
            var send = await NextAsync();
            send.Keys.Should().Equal(key);
            send.Result.SetResult(true);
        }

        (await Task.WhenAll(published.Prepend(held)).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
        await IdleAsync();
    }

    [Fact]
    public async Task An_entry_holds_at_most_128_keys_and_the_next_key_opens_another()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();

        var published = Enumerable.Range(1, RemovalMerger.MaxKeys + 1).Select(i => Publish($"k{i}")).ToArray();
        inFlight.Result.SetResult(true);

        var full = await NextAsync();
        full.Keys.Should().HaveCount(RemovalMerger.MaxKeys);
        full.Merged.Should().BeTrue();
        full.Result.SetResult(true);
        var rest = await NextAsync();
        rest.Keys.Should().Equal($"k{RemovalMerger.MaxKeys + 1}");
        rest.Merged.Should().BeFalse();
        rest.Result.SetResult(true);
        (await Task.WhenAll(published.Prepend(held)).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task An_entry_holds_at_most_16_KiB_of_key_characters()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();
        var third = RemovalMerger.MaxKeyChars / 3;

        // Three keys of a third of the bound plus one character each do not fit one entry; two do.
        string[] keys = [.. Enumerable.Range(0, 3).Select(i => i.ToString(CultureInfo.InvariantCulture) + new string('k', third))];
        var published = keys.Select(Publish).ToArray();
        inFlight.Result.SetResult(true);

        var one = await NextAsync();
        one.Keys.Should().Equal(keys[0], keys[1]);
        one.Result.SetResult(true);
        var two = await NextAsync();
        two.Keys.Should().Equal(keys[2]);
        two.Result.SetResult(true);
        (await Task.WhenAll(published.Prepend(held)).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task With_the_waiting_entries_full_a_new_key_is_published_alone_at_once_and_not_queued()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();

        // Each key fills the character bound by itself, so each takes an entry: eight wait, a ninth is open.
        var keys = Enumerable.Range(0, RemovalMerger.MaxWaitingEntries + 1).Select(Big).ToArray();
        var published = keys.Select(Publish).ToArray();

        var overflowKey = "one-too-many-" + new string('k', RemovalMerger.MaxKeyChars);
        var overflow = Publish(overflowKey);

        var alone = await NextAsync();
        alone.Keys.Should().Equal(overflowKey);
        alone.Merged.Should().BeFalse("the key goes out as the lone event");
        overflow.IsCompleted.Should().BeFalse("its caller gets the result of its own publish");
        _sut.Waiting.Should().Be(keys.Length, "the key is not added to a waiting entry");
        alone.Result.SetResult(false);
        (await overflow.WaitAsync(Ct)).Should().BeFalse("the result of that publish");

        inFlight.Result.SetResult(true);
        foreach (var key in keys)
        {
            var send = await NextAsync();
            // The entries are sent in the order they closed.
            send.Keys.Should().Equal(key);
            send.Result.SetResult(true);
        }

        (await Task.WhenAll(published.Prepend(held)).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
        _sends.Reader.TryRead(out _).Should().BeFalse("the overflow key was published once");
    }

    [Fact]
    public async Task With_the_waiting_entries_full_a_new_key_whose_publish_throws_is_answered_false_and_the_queue_still_goes_out()
    {
        Behave = send => send.Keys[0].StartsWith("one-too-many", StringComparison.Ordinal) ? throw new InvalidOperationException("the publish threw") : Held(send);
        var held = Publish("held");
        var inFlight = await NextAsync();
        var keys = Enumerable.Range(0, RemovalMerger.MaxWaitingEntries + 1).Select(Big).ToArray();
        var published = keys.Select(Publish).ToArray();

        var (completed, result) = Outcome(_sut.PublishAsync("one-too-many-" + new string('k', RemovalMerger.MaxKeyChars)));

        (completed, result).Should().Be((true, false), "a publish that throws counts as not published");
        (await NextAsync()).Keys[0].Should().StartWith("one-too-many", "the key was published alone");
        _sut.Waiting.Should().Be(keys.Length);
        inFlight.Result.SetResult(true);
        foreach (var key in keys)
        {
            var send = await NextAsync();
            send.Keys.Should().Equal(key);
            send.Result.SetResult(true);
        }

        (await WithinBoundAsync(Task.WhenAll(published.Prepend(held)), "every caller is answered")).Should().OnlyContain(sent => sent);
        await IdleAsync();
    }

    // Before the stop, the waiting entries of this setup are sent: An_entry_holds_at_most_128_keys_and_the_next_key_opens_another.
    [Fact]
    public async Task Once_the_stop_is_cancelled_the_waiting_entries_are_answered_false_and_not_sent()
    {
        using var stop = new CancellationTokenSource();
        var publishes = 0;
        var firstSend = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        ValueTask<bool> Send()
        {
            if (Interlocked.Increment(ref publishes) == 1)
            {
                started.TrySetResult();
                return new ValueTask<bool>(firstSend.Task);
            }

            return new ValueTask<bool>(true);
        }

        var sut = new RemovalMerger(_ => Send(), _ => Send(), stop: stop.Token);
        var held = sut.PublishAsync("held").AsTask();
        await WithinBoundAsync(started.Task, "the first publish started");

        // Two entries wait: a full one of 128 keys and one of a single key.
        var waiting = Enumerable.Range(1, RemovalMerger.MaxKeys + 1).Select(i => sut.PublishAsync($"k{i}").AsTask()).ToArray();
        sut.Waiting.Should().BeGreaterThan(0);
        await stop.CancelAsync();
        firstSend.SetResult(true);

        (await WithinBoundAsync(held, "the held publish is answered")).Should().BeTrue("its own publish ended");
        (await WithinBoundAsync(Task.WhenAll(waiting), "the waiting callers are answered")).Should().OnlyContain(sent => !sent);
        await IdleAsync(sut);
        publishes.Should().Be(1, "nothing was sent after the stop");
        sut.Waiting.Should().Be(0);
    }

    [Fact]
    public async Task The_idle_wait_ends_only_once_no_send_is_in_flight_and_nothing_waits()
    {
        var first = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sends = 0;

        ValueTask<bool> Send()
        {
            if (Interlocked.Increment(ref sends) == 1)
            {
                return new ValueTask<bool>(first.Task);
            }

            secondStarted.TrySetResult();
            return new ValueTask<bool>(second.Task);
        }

        var sut = new RemovalMerger(_ => Send(), _ => Send());
        sut.IdleAsync().IsCompleted.Should().BeTrue("nothing was sent yet");

        var held = sut.PublishAsync("held").AsTask();
        var waiting = sut.PublishAsync("waits").AsTask();
        var idle = sut.IdleAsync();
        idle.IsCompleted.Should().BeFalse("the first send is in flight");

        first.SetResult(true);
        await WithinBoundAsync(secondStarted.Task, "the waiting entry's send started");
        idle.IsCompleted.Should().BeFalse("the waiting entry's send is in flight");

        second.SetResult(true);
        await WithinBoundAsync(idle, "the merger went idle");
        (await WithinBoundAsync(held, "the held publish is answered")).Should().BeTrue();
        (await WithinBoundAsync(waiting, "the waiting publish is answered")).Should().BeTrue();
        sut.IdleAsync().IsCompleted.Should().BeTrue("a merger at rest has nothing to wait for");
    }

    [Fact]
    public async Task One_caller_starts_at_most_the_inline_sends_and_the_thread_pool_goes_on_with_the_rest()
    {
        const int rounds = 50;
        var threads = new ConcurrentQueue<int>();
        var added = 0;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var answers = new ConcurrentQueue<Task<bool>>();
        RemovalMerger? sut = null;

        // Every send ends at once and adds one more removal, so the queue does not empty by itself for the rounds.
        ValueTask<bool> Sent()
        {
            threads.Enqueue(Environment.CurrentManagedThreadId);
            var round = Interlocked.Increment(ref added);
            if (round < rounds)
            {
                answers.Enqueue(sut!.PublishAsync($"round{round}").AsTask());
            }
            else
            {
                done.TrySetResult();
            }

            return new ValueTask<bool>(true);
        }

        sut = new RemovalMerger(_ => Sent(), _ => Sent());

        // A thread of its own, so that no send of the thread pool shares its id.
        var (callerThread, first, startedOnCaller) = await Task.Factory.StartNew(
            () =>
            {
                var publish = sut.PublishAsync("first");
                var id = Environment.CurrentManagedThreadId;
                return (id, publish.IsCompletedSuccessfully, threads.Count(thread => thread == id));
            },
            Ct,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);

        first.Should().BeTrue("the first caller is not held by the sends of the others");
        startedOnCaller.Should().Be(RemovalMerger.MaxInlineSends + 1, "its own publish, then the inline sends the merger allows one caller");
        await WithinBoundAsync(done.Task, "the rounds ended");
        (await WithinBoundAsync(Task.WhenAll(answers), "every caller is answered")).Should().OnlyContain(sent => sent);
        await IdleAsync(sut);
        threads.Should().HaveCount(rounds);
        threads.Count(thread => thread == callerThread).Should().Be(startedOnCaller, "the rest was sent from the thread pool");
    }

    [Fact]
    public async Task A_key_that_already_waits_shares_its_entry_and_both_callers_complete()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();

        var one = Publish("b");
        var two = Publish("b");
        _sut.Waiting.Should().Be(1, "the key waits once");
        inFlight.Result.SetResult(true);
        var send = await NextAsync();
        send.Keys.Should().Equal("b");
        send.Result.SetResult(true);

        (await Task.WhenAll(first, one, two).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("the key was sent once");
    }

    [Fact]
    public async Task A_key_that_waits_in_a_full_entry_shares_that_entry_and_is_not_queued_twice()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();

        // 129 keys: the first 128 close one entry, the last opens another.
        var published = Enumerable.Range(1, RemovalMerger.MaxKeys + 1).Select(i => Publish($"k{i}")).ToList();
        _sut.Waiting.Should().Be(RemovalMerger.MaxKeys + 1);

        var again = Publish("k1");

        _sut.Waiting.Should().Be(RemovalMerger.MaxKeys + 1, "the key waits in the full entry already, and joins it");
        inFlight.Result.SetResult(true);
        var full = await NextAsync();
        full.Keys.Should().Contain("k1").And.HaveCount(RemovalMerger.MaxKeys);
        again.IsCompleted.Should().BeFalse("it shares the entry that is in flight");
        full.Result.SetResult(true);
        var rest = await NextAsync();
        rest.Keys.Should().Equal($"k{RemovalMerger.MaxKeys + 1}");
        rest.Result.SetResult(true);

        published.Add(again);
        (await Task.WhenAll(published.Prepend(held)).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("k1 was not queued twice");
    }

    [Fact]
    public async Task A_key_whose_entry_is_being_sent_is_a_new_removal()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();
        var second = Publish("b");
        inFlight.Result.SetResult(true);
        var sending = await NextAsync();
        sending.Keys.Should().Equal("b");

        var again = Publish("b");

        _sut.Waiting.Should().Be(1, "the entry being sent does not count as waiting");
        sending.Result.SetResult(true);
        var next = await NextAsync();
        next.Keys.Should().Equal("b");
        next.Result.SetResult(true);
        (await Task.WhenAll(first, second, again).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task The_key_in_flight_arriving_again_is_a_new_removal()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();

        var again = Publish("a");

        _sut.Waiting.Should().Be(1);
        inFlight.Result.SetResult(true);
        var next = await NextAsync();
        next.Keys.Should().Equal("a");
        next.Result.SetResult(true);
        (await Task.WhenAll(first, again).WaitAsync(Ct)).Should().OnlyContain(sent => sent);
    }

    [Fact]
    public async Task A_failed_send_answers_its_callers_false_and_the_entries_after_it_still_go_out()
    {
        Behave = Held;
        var held = Publish("held");
        var inFlight = await NextAsync();
        var failing = Publish(Big(0));
        var later = Publish(Big(1));

        inFlight.Result.SetResult(true);
        var first = await NextAsync();
        first.Result.SetResult(false);
        var second = await NextAsync();
        second.Result.SetResult(true);

        (await held.WaitAsync(Ct)).Should().BeTrue();
        (await failing.WaitAsync(Ct)).Should().BeFalse();
        (await later.WaitAsync(Ct)).Should().BeTrue();
        await IdleAsync();
    }

    [Fact]
    public async Task A_send_that_throws_counts_as_not_published_and_the_flow_goes_on()
    {
        Behave = send => send.Keys[0] == Big(0) ? throw new InvalidOperationException("the publish threw") : Held(send);
        var held = Publish("held");
        var inFlight = await NextAsync();
        var throwing = Publish(Big(0));
        var later = Publish(Big(1));

        inFlight.Result.SetException(new InvalidOperationException("the first publish threw"));
        await NextAsync();
        var next = await NextAsync();
        next.Result.SetResult(true);

        (await held.WaitAsync(Ct)).Should().BeFalse("its own publish threw");
        (await throwing.WaitAsync(Ct)).Should().BeFalse();
        (await later.WaitAsync(Ct)).Should().BeTrue("the entry after it went out");
        await IdleAsync();
    }

    [Fact]
    public void A_lone_send_that_throws_before_it_returns_is_answered_false_and_the_merger_is_idle()
    {
        Behave = static _ => throw new InvalidOperationException("the publish threw");

        var (completed, result) = Outcome(_sut.PublishAsync("a"));

        (completed, result).Should().Be((true, false));
        _sut.IsIdle.Should().BeTrue();
    }

    [Fact]
    public async Task A_flow_that_ends_abnormally_answers_every_waiting_caller_false_and_the_next_key_starts_again()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();
        var waiting = new[] { Publish("b"), Publish(Big(0)), Publish(Big(1)) };

        inFlight.Result.SetException(new OutOfMemoryException());

        var act = async () => await first.WaitAsync(Ct);
        await act.Should().ThrowAsync<OutOfMemoryException>();
        (await Task.WhenAll(waiting).WaitAsync(Ct)).Should().OnlyContain(sent => !sent, "nobody waits forever");
        _sut.IsIdle.Should().BeTrue();
        _sut.Waiting.Should().Be(0);
        Behave = static _ => new ValueTask<bool>(true);
        Outcome(_sut.PublishAsync("c")).Should().Be((true, true), "the next key starts again");
    }

    [Fact]
    public async Task An_entry_whose_send_ends_abnormally_answers_its_callers_and_every_other_waiting_caller_false()
    {
        Behave = send => send.Merged ? throw new OutOfMemoryException() : Held(send);
        var first = Publish("a");
        var inFlight = await NextAsync();
        var waiting = new[] { Publish("b"), Publish("c"), Publish(Big(0)) };

        inFlight.Result.SetResult(true);

        var act = async () => await first.WaitAsync(Ct);
        await act.Should().ThrowAsync<OutOfMemoryException>();
        (await Task.WhenAll(waiting).WaitAsync(Ct)).Should().OnlyContain(sent => !sent);
        _sut.IsIdle.Should().BeTrue();
    }

    [Fact]
    public async Task After_the_flow_went_idle_a_new_key_is_published_inline_again()
    {
        Behave = Held;
        var first = Publish("a");
        var inFlight = await NextAsync();
        var second = Publish("b");
        inFlight.Result.SetResult(true);
        (await NextAsync()).Result.SetResult(true);
        await Task.WhenAll(first, second).WaitAsync(Ct);
        await IdleAsync();

        Behave = static _ => new ValueTask<bool>(true);
        var (completed, result) = Outcome(_sut.PublishAsync("c"));

        (completed, result).Should().Be((true, true));
        (await NextAsync()).Keys.Should().Equal("c");
    }

    [Fact]
    public async Task Many_concurrent_callers_are_all_answered_and_every_key_is_published_at_least_once()
    {
        const int threads = 16;
        const int perThread = 400;
        const int distinct = 50;
        var published = new ConcurrentDictionary<string, int>();
        var sut = new RemovalMerger(
            key => Sent([key]),
            keys => Sent([.. keys]));
        var answers = new ConcurrentBag<Task<bool>>();
        using var start = new Barrier(threads);

        ValueTask<bool> Sent(string[] keys)
        {
            foreach (var key in keys)
            {
                published.AddOrUpdate(key, 1, static (_, count) => count + 1);
            }

            // Half of the sends end at once and half later, from another thread.
            return Random.Shared.Next(2) == 0
                ? new ValueTask<bool>(true)
                : new ValueTask<bool>(Task.Run(async () =>
                {
                    await Task.Yield();
                    return true;
                }));
        }

        var callers = Enumerable.Range(0, threads).Select(thread => Task.Factory.StartNew(
            () =>
            {
                start.SignalAndWait(Ct);
                for (var i = 0; i < perThread; i++)
                {
                    answers.Add(sut.PublishAsync($"k{((thread * perThread) + i) % distinct}").AsTask());
                }
            },
            Ct,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default)).ToArray();
        await Task.WhenAll(callers).WaitAsync(TimeSpan.FromSeconds(60), Ct);

        var all = await Task.WhenAll(answers).WaitAsync(TimeSpan.FromSeconds(60), Ct);
        all.Should().HaveCount(threads * perThread);
        all.Should().OnlyContain(sent => sent, "every caller is answered, and with the result of a publish that went out");
        published.Keys.Should().BeEquivalentTo(Enumerable.Range(0, distinct).Select(i => $"k{i}"), "every key was published at least once");
        await IdleAsync(sut);
        sut.Waiting.Should().Be(0);
    }

    private static (bool Completed, bool Result) Outcome(ValueTask<bool> publish) => publish.IsCompletedSuccessfully ? (true, publish.Result) : (false, false);

    private static string Big(int i) => i.ToString("D4", CultureInfo.InvariantCulture) + new string('k', RemovalMerger.MaxKeyChars);

    private static ValueTask<bool> Held(Send send) => new(send.Result.Task);

    // A wait that a regression would never end fails after the bound instead of at the end of the run.
    private static async Task<T> WithinBoundAsync<T>(Task<T> task, string what)
    {
        try
        {
            return await task.WaitAsync(Bound, Ct);
        }
        catch (TimeoutException)
        {
            throw new TimeoutException($"Not done within {Bound.TotalSeconds:0} seconds: {what}.");
        }
    }

    private static async Task WithinBoundAsync(Task task, string what)
    {
        try
        {
            await task.WaitAsync(Bound, Ct);
        }
        catch (TimeoutException)
        {
            throw new TimeoutException($"Not done within {Bound.TotalSeconds:0} seconds: {what}.");
        }
    }

    // The bound only turns an idle state that never comes into a failure; it is not a delay.
    private static async Task IdleAsync(RemovalMerger merger)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(20));
        while (!merger.IsIdle)
        {
            bound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private ValueTask<bool> Record(Send send)
    {
        _sends.Writer.TryWrite(send);
        return Behave(send);
    }

    private Task<bool> Publish(string key) => _sut.PublishAsync(key).AsTask();

    private async Task<Send> NextAsync() => await WithinBoundAsync(_sends.Reader.ReadAsync(Ct).AsTask(), "the next send started");

    // The flow answers the callers before it looks for more, so a test that needs it ended waits for that.
    private Task IdleAsync() => IdleAsync(_sut);

    private sealed class Send(string[] keys, bool merged)
    {
        public string[] Keys { get; } = keys;

        /// <summary>True for a send of the entry of several keys, false for the lone event.</summary>
        public bool Merged { get; } = merged;

        public TaskCompletionSource<bool> Result { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
