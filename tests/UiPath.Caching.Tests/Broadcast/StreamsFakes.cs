using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Broadcast;

/// <summary>A connector, and the errors a server answers the Streams probe with.</summary>
internal static class StreamsFakes
{
    internal static RedisServerException UnknownCommand() => new(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'XGROUP', with args beginning with: 'CREATE'");

    internal static RedisServerException NoPermission() => new(RedisErrorKind.None, CommandFlags.None, "NOPERM User app has no permissions to run the 'xgroup' command");

    internal static IRedisConnector Connector(out IDatabase database, out IServer primary)
    {
        var connector = Substitute.For<IRedisConnector>();
        database = Substitute.For<IDatabase>();
        primary = Substitute.For<IServer>();
        database.StreamCreateConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>(), Arg.Any<bool>(), Arg.Any<CommandFlags>()).Returns(true);
        database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        database.StreamAddAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>(), Arg.Any<long?>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), Arg.Any<CommandFlags>()).Returns(new RedisValue("1-0"));
        database.RereadFails(NoGroup());
        connector.Database.Returns(database);
        connector.GetPrimaries().Returns([primary]);
        return connector;
    }

    internal static RedisServerException NoGroup() => new(RedisErrorKind.None, CommandFlags.None, "NOGROUP No such key 'app:streams:capability-probe' or consumer group 'g'");

    /// <summary>The group read of the quirk check fails with <paramref name="error"/>.</summary>
    internal static void RereadFails(this IDatabase database, Exception error) =>
        database.StreamReadGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>(), Arg.Any<int?>(), Arg.Any<CommandFlags>()).ThrowsAsync(error);

    internal static void ProbeFails(this IDatabase database, Exception error) =>
        database.StreamCreateConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>(), Arg.Any<bool>(), Arg.Any<CommandFlags>()).ThrowsAsync(error);

    /// <summary>Matches the probe key of <paramref name="settings"/>, whatever the suffix that makes it a capability's own.</summary>
    internal static RedisKey ProbeKey(StreamsProbeSettings settings) =>
        Arg.Is<RedisKey>(key => key.ToString().StartsWith(settings.ProbeKey.ToString(), StringComparison.Ordinal));

    /// <summary>The distinct keys the group was created on.</summary>
    internal static List<string> ProbeKeysUsed(IDatabase database) => database.ReceivedCalls()
        .Where(call => call.GetMethodInfo().Name == nameof(IDatabase.StreamCreateConsumerGroupAsync))
        .Select(call => call.GetArguments()[0]!.ToString()!)
        .Distinct()
        .ToList();

    internal static StreamsProbeSettings Settings(StreamsUnsupportedAction action = StreamsUnsupportedAction.PubSub, bool useOnQuirkServers = false, ILogger? logger = null, TimeProvider? clock = null) =>
        new(new RedisKey("app:streams:capability-probe"), action, useOnQuirkServers, logger ?? new RecordedLogger(), clock ?? new ManualTimeProvider());

    /// <summary>Waits for the decision on the capability's clock, which a fake one does not move, so a probe that never decides ends the wait at a real 30 s.</summary>
    internal static Task<StreamsState> DecidedWithinAsync(this BroadcastCapability capability, TimeSpan wait, CancellationToken token) =>
        capability.WaitDecidedAsync(wait, token).WaitAsync(TimeSpan.FromSeconds(30), token);

    /// <summary>Reads the next signal, ending the wait at a real 30 s if none comes.</summary>
    internal static Task<T> ReadWithinAsync<T>(this ChannelReader<T> reader, CancellationToken token) =>
        reader.ReadAsync(token).AsTask().WaitAsync(TimeSpan.FromSeconds(30), token);

    /// <summary>Waits for the probe to decide, moving the clock past each retry delay until it does.</summary>
    internal static async Task<StreamsState> DecidedAsync(BroadcastCapability capability, ManualTimeProvider clock, CancellationToken token)
    {
        var decided = capability.WaitDecidedAsync(Timeout.InfiniteTimeSpan, token);
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(token);
        bound.CancelAfter(TimeSpan.FromSeconds(30));
        while (!decided.IsCompleted)
        {
            clock.Advance(capability.MaxRetryDelay);
            await Task.Yield();
            bound.Token.ThrowIfCancellationRequested();
        }

        return await decided;
    }

    /// <summary>A capability for a connector of its own, with its retries sped up.</summary>
    internal static BroadcastCapability Capability(IRedisConnector connector)
    {
        var capability = BroadcastCapability.For(connector);
        capability.InitialRetryDelay = TimeSpan.FromMilliseconds(5);
        capability.MaxRetryDelay = TimeSpan.FromMilliseconds(20);
        return capability;
    }
}
