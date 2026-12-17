using System.Threading.Channels;

namespace UiPath.Caching.Migration.Tests;

public sealed class RemovalMergerTests
{
    private readonly Channel<Send> _sends = Channel.CreateUnbounded<Send>();
    private readonly RemovalMerger _sut;

    public RemovalMergerTests()
    {
        _sut = new RemovalMerger(keys =>
        {
            if (ThrowOnSend)
            {
                throw new InvalidOperationException("the publish threw");
            }

            var send = new Send([.. keys]);
            _sends.Writer.TryWrite(send);
            return new ValueTask<bool>(send.Result.Task);
        });
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private bool ThrowOnSend { get; set; }

    [Fact]
    public async Task A_lone_key_is_sent_alone()
    {
        var published = _sut.PublishAsync("a");

        var send = await NextAsync();
        send.Keys.Should().Equal("a");
        published.IsCompleted.Should().BeFalse("the caller waits for the send");
        send.Result.SetResult(true);

        (await published.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task Keys_that_arrive_while_a_send_is_in_flight_go_out_together_in_the_next_send()
    {
        var first = _sut.PublishAsync("a");
        var inFlight = await NextAsync();

        var second = _sut.PublishAsync("b");
        var third = _sut.PublishAsync("c");
        inFlight.Result.SetResult(true);
        var next = await NextAsync();

        (await first.WaitAsync(Ct)).Should().BeTrue();
        next.Keys.Should().BeEquivalentTo(["b", "c"]);
        second.IsCompleted.Should().BeFalse("its entry is still being sent");
        third.IsCompleted.Should().BeFalse();
        next.Result.SetResult(true);
        (await second.WaitAsync(Ct)).Should().BeTrue();
        (await third.WaitAsync(Ct)).Should().BeTrue();
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("nothing else was sent");
    }

    [Fact]
    public async Task A_key_that_is_already_waiting_is_sent_once_and_both_callers_complete()
    {
        _ = _sut.PublishAsync("a");
        var inFlight = await NextAsync();

        var one = _sut.PublishAsync("b");
        var other = _sut.PublishAsync("b");
        inFlight.Result.SetResult(true);
        var next = await NextAsync();
        next.Result.SetResult(true);

        next.Keys.Should().Equal("b");
        (await one.WaitAsync(Ct)).Should().BeTrue();
        (await other.WaitAsync(Ct)).Should().BeTrue();
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("the key went out once");
    }

    [Fact]
    public async Task A_key_that_arrives_after_its_entry_was_taken_is_sent_again_in_the_next_entry()
    {
        var first = _sut.PublishAsync("a");
        var inFlight = await NextAsync();

        var again = _sut.PublishAsync("a");
        inFlight.Result.SetResult(true);
        var next = await NextAsync();

        next.Keys.Should().Equal("a");
        next.Result.SetResult(true);
        (await first.WaitAsync(Ct)).Should().BeTrue();
        (await again.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task An_entry_is_split_at_the_key_bound()
    {
        _ = _sut.PublishAsync("held");
        var inFlight = await NextAsync();

        var keys = Enumerable.Range(0, RemovalMerger.MaxKeys + 1).Select(i => $"k{i}").ToArray();
        var published = keys.Select(_sut.PublishAsync).ToArray();
        inFlight.Result.SetResult(true);
        var full = await NextAsync();
        full.Result.SetResult(true);
        var rest = await NextAsync();
        rest.Result.SetResult(true);

        full.Keys.Should().HaveCount(RemovalMerger.MaxKeys).And.BeEquivalentTo(keys.Take(RemovalMerger.MaxKeys));
        rest.Keys.Should().Equal(keys[^1]);
        (await Task.WhenAll(published).WaitAsync(Ct)).Should().OnlyContain(result => result);
    }

    [Fact]
    public async Task A_key_that_is_already_in_a_full_entry_still_shares_it()
    {
        _ = _sut.PublishAsync("held");
        var inFlight = await NextAsync();

        var keys = Enumerable.Range(0, RemovalMerger.MaxKeys).Select(i => $"k{i}").ToArray();
        var published = keys.Select(_sut.PublishAsync).Append(_sut.PublishAsync("k5")).ToArray();
        inFlight.Result.SetResult(true);
        var next = await NextAsync();
        next.Result.SetResult(true);

        next.Keys.Should().HaveCount(RemovalMerger.MaxKeys);
        (await Task.WhenAll(published).WaitAsync(Ct)).Should().OnlyContain(result => result);
        await IdleAsync();
        _sends.Reader.TryRead(out _).Should().BeFalse("the repeated key took no entry of its own");
    }

    [Fact]
    public async Task An_entry_is_split_at_the_character_bound()
    {
        _ = _sut.PublishAsync("held");
        var inFlight = await NextAsync();

        var half = RemovalMerger.MaxKeyChars / 2;
        var keys = new[] { new string('a', half), new string('b', half), new string('c', 1) };
        var published = keys.Select(_sut.PublishAsync).ToArray();
        inFlight.Result.SetResult(true);
        var full = await NextAsync();
        full.Result.SetResult(true);
        var rest = await NextAsync();
        rest.Result.SetResult(true);

        full.Keys.Should().BeEquivalentTo(keys.Take(2), "two keys fill the bound exactly");
        rest.Keys.Should().Equal(keys[2]);
        (await Task.WhenAll(published).WaitAsync(Ct)).Should().OnlyContain(result => result);
    }

    [Fact]
    public async Task A_key_longer_than_the_bound_is_sent_alone()
    {
        _ = _sut.PublishAsync("held");
        var inFlight = await NextAsync();

        var tooLong = new string('x', RemovalMerger.MaxKeyChars + 1);
        var published = new[] { _sut.PublishAsync(tooLong), _sut.PublishAsync("b") };
        inFlight.Result.SetResult(true);
        var alone = await NextAsync();
        alone.Result.SetResult(true);
        var after = await NextAsync();
        after.Result.SetResult(true);

        alone.Keys.Should().Equal(tooLong);
        after.Keys.Should().Equal("b");
        (await Task.WhenAll(published).WaitAsync(Ct)).Should().OnlyContain(result => result);
    }

    [Fact]
    public async Task A_failed_send_answers_false_to_every_key_of_its_entry_and_the_next_entry_is_still_sent()
    {
        _ = _sut.PublishAsync("a");
        var inFlight = await NextAsync();
        var one = _sut.PublishAsync("b");
        var two = _sut.PublishAsync("c");
        inFlight.Result.SetResult(true);
        var failing = await NextAsync();
        var third = _sut.PublishAsync("d");

        failing.Result.SetResult(false);
        var last = await NextAsync();
        last.Result.SetResult(true);

        failing.Keys.Should().BeEquivalentTo(["b", "c"]);
        (await one.WaitAsync(Ct)).Should().BeFalse();
        (await two.WaitAsync(Ct)).Should().BeFalse();
        last.Keys.Should().Equal("d");
        (await third.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_publish_that_throws_answers_false_and_the_merger_keeps_working()
    {
        ThrowOnSend = true;
        (await _sut.PublishAsync("a").WaitAsync(Ct)).Should().BeFalse();
        await IdleAsync();
        ThrowOnSend = false;

        var published = _sut.PublishAsync("b");
        var send = await NextAsync();
        send.Result.SetResult(true);

        send.Keys.Should().Equal("b");
        (await published.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_publish_that_fails_later_answers_false_and_the_merger_keeps_working()
    {
        var published = _sut.PublishAsync("a");
        var send = await NextAsync();
        send.Result.SetException(new InvalidOperationException("the broker failed"));

        (await published.WaitAsync(Ct)).Should().BeFalse();
        var next = _sut.PublishAsync("b");
        var again = await NextAsync();
        again.Result.SetResult(true);
        (await next.WaitAsync(Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task With_the_waiting_entries_full_a_new_key_is_answered_false_at_once()
    {
        _ = _sut.PublishAsync("held");
        var inFlight = await NextAsync();

        // Each key fills the character bound by itself, so each takes an entry: eight wait, a ninth is open.
        var keys = Enumerable.Range(0, RemovalMerger.MaxWaitingEntries + 1).Select(i => i.ToString("D4") + new string('k', RemovalMerger.MaxKeyChars)).ToArray();
        var published = keys.Select(_sut.PublishAsync).ToArray();

        var refused = _sut.PublishAsync("one-too-many-" + new string('k', RemovalMerger.MaxKeyChars));
        refused.IsCompletedSuccessfully.Should().BeTrue("a topic that takes nothing must not grow a queue");
        (await refused).Should().BeFalse();

        inFlight.Result.SetResult(true);
        foreach (var key in keys)
        {
            var send = await NextAsync();
            // The entries are sent in the order they closed.
            send.Keys.Should().Equal(key);
            send.Result.SetResult(true);
        }

        (await Task.WhenAll(published).WaitAsync(Ct)).Should().OnlyContain(result => result);
    }

    [Fact]
    public async Task After_the_drain_went_idle_a_new_key_starts_a_new_drain()
    {
        var first = _sut.PublishAsync("a");
        (await NextAsync()).Result.SetResult(true);
        await first.WaitAsync(Ct);
        await IdleAsync();

        var second = _sut.PublishAsync("b");
        var send = await NextAsync();
        send.Result.SetResult(true);

        send.Keys.Should().Equal("b");
        (await second.WaitAsync(Ct)).Should().BeTrue();
    }

    private async Task<Send> NextAsync() => await _sends.Reader.ReadAsync(Ct);

    // The drain answers the callers before it looks for more, so a test that needs it ended waits for that.
    private async Task IdleAsync()
    {
        // The bound only turns an idle state that never comes into a failure; it is not a delay.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(20));
        while (!_sut.IsIdle)
        {
            bound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private sealed class Send(string[] keys)
    {
        public string[] Keys { get; } = keys;

        public TaskCompletionSource<bool> Result { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
