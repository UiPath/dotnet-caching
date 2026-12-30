using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A server that did not answer the script check says nothing about its scripts, so the probe asks again and then fails; only a refusal makes a side one without scripts.
public sealed class SideProbeUnansweredTests
{
    private static readonly TimeSpan Pause = TimeSpan.FromSeconds(1);
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("timeout")]
    [InlineData("connection")]
    [InlineData("loading")]
    public async Task A_script_check_that_got_no_answer_is_asked_again_after_a_pause_and_finds_the_scripts(string cause)
    {
        var asked = 0;
        var (source, peer) = Sides(() => ++asked == 1 ? Task.FromException<RedisResult>(Fault(cause)) : Reply(1));

        var probing = ProbeAsync(source, peer);
        await _clock.WhenTimersCreatedAsync(0);
        probing.IsCompleted.Should().BeFalse("the second try waits for the pause");
        _clock.Advance(Pause);
        var caps = await probing;

        caps.Scripts.Should().BeTrue();
        caps.Notes("src").Should().NotContain(note => note.Contains("script", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Each_try_uses_keys_of_its_own_so_a_late_command_of_an_earlier_try_cannot_disturb_it()
    {
        var asked = 0;
        var (source, peer) = Sides(() => ++asked == 1 ? Task.FromException<RedisResult>(Fault("timeout")) : Reply(1));

        var probing = ProbeAsync(source, peer);
        await _clock.WhenTimersCreatedAsync(0);
        var first = peer.WrittenKeys.Distinct().ToArray();
        peer.WrittenKeys.Clear();
        _clock.Advance(Pause);
        await probing;

        first.Should().NotBeEmpty();
        peer.WrittenKeys.Should().NotBeEmpty().And.NotContain(first);
        source.Deletions.SelectMany(static keys => keys).Should().Contain(peer.WrittenKeys, "every try deletes its keys");
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("connection")]
    [InlineData("loading")]
    public async Task A_script_check_that_never_gets_an_answer_fails_the_probe_after_three_tries(string cause)
    {
        var asked = 0;
        var fault = Fault(cause);
        var (source, peer) = Sides(() =>
        {
            asked++;
            return Task.FromException<RedisResult>(fault);
        });

        var probing = ProbeAsync(source, peer);
        for (var pause = 0; pause < 2; pause++)
        {
            await _clock.WhenTimersCreatedAsync(pause);
            _clock.Advance(Pause);
        }

        (await FluentActions.Awaiting(() => probing).Should().ThrowAsync<Exception>()).Which.Should().BeSameAs(fault);
        asked.Should().Be(3);
    }

    [Theory]
    [InlineData("NOPERM User default has no permissions to run the 'eval' command")]
    [InlineData("ERR unknown command 'EVAL'")]
    public async Task A_server_that_refuses_the_script_is_asked_once_and_has_no_scripts(string refusal)
    {
        var asked = 0;
        var (source, peer) = Sides(() =>
        {
            asked++;
            return Task.FromException<RedisResult>(Error(refusal));
        });

        var caps = await ProbeAsync(source, peer);

        caps.Scripts.Should().BeFalse();
        caps.WatchedTransactions.Should().BeTrue();
        asked.Should().Be(1);
        _clock.TimersCreated.Should().Be(0);
    }

    [Fact]
    public async Task A_stop_ends_the_pause_between_two_tries()
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var (source, peer) = Sides(() => Task.FromException<RedisResult>(Fault("timeout")));

        var probing = SideProbe.ProbeAsync(source.Database, "move:", "move:*", timeProvider: _clock, competingDatabase: peer.Database, cancellationToken: stop.Token);
        await _clock.WhenTimersCreatedAsync(0);
        await stop.CancelAsync();

        await FluentActions.Awaiting(() => probing).Should().ThrowAsync<OperationCanceledException>();
    }

    private static (FakeSide Source, FakeSide Peer) Sides(Func<Task<RedisResult>> script)
    {
        var primary = new FakePrimary(new DnsEndPoint("redis", 6379));
        return (new FakeSide(primary) { AtomicProbe = script }, new FakeSide(primary) { AtomicProbe = () => Reply(0) });
    }

    private static Task<RedisResult> Reply(int value) => Task.FromResult(RedisResult.Create(value));

    private static Exception Fault(string cause) => cause switch
    {
        "timeout" => new RedisTimeoutException(CommandFlags.None, "lost EVAL reply", CommandStatus.Sent),
        "connection" => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "disconnected", null, CommandStatus.Sent),
        _ => Error("LOADING Redis is loading the dataset in memory"),
    };

    private static RedisServerException Error(string message) => new(RedisErrorKind.None, CommandFlags.None, message);

    private Task<SideCapabilities> ProbeAsync(FakeSide source, FakeSide peer) =>
        SideProbe.ProbeAsync(source.Database, "move:", "move:*", timeProvider: _clock, competingDatabase: peer.Database, cancellationToken: Ct);
}
