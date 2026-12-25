using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The connection of one node: it is lost before or after its next command runs, and every later command fails until it is back.
internal sealed class LostConnection
{
    private Phase _phase;

    private enum Phase
    {
        Up,
        LosesAnswer,
        Down,
    }

    public static async Task<TReply> LoseAsync<TReply>(Task<TReply>? sent)
    {
        if (sent is not null)
        {
            await sent;
        }

        throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "The connection was lost.", null, sent is null ? CommandStatus.WaitingToBeSent : CommandStatus.Sent);
    }

    public void Lose(bool answerOnly) => _phase = answerOnly ? Phase.LosesAnswer : Phase.Down;

    public void Restore() => _phase = Phase.Up;

    public IDatabase Wrap(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
    {
        if (method.Name is nameof(IDatabase.CreateTransaction) or nameof(IDatabase.CreateBatch))
        {
            return Queued(database, method, args);
        }

        return typeof(Task).IsAssignableFrom(method.ReturnType) && Next() is { } sends ? Lost(method, database, args, sends) : InterceptingProxy.Proceed;
    });

    private static object? Lost(MethodInfo method, object target, object?[] args, bool sends) =>
        typeof(LostConnection).GetMethod(nameof(LoseAsync))!.MakeGenericMethod(method.ReturnType.GetGenericArguments()[0]).Invoke(null, [sends ? method.Invoke(target, args) : null]);

    // A transaction is lost as one command; each command of a batch has an answer of its own.
    private object? Queued(IDatabase database, MethodInfo method, object?[] args)
    {
        if (Next() is not { } sends)
        {
            return InterceptingProxy.Proceed;
        }

        return method.Invoke(database, args) switch
        {
            ITransaction transaction => InterceptingProxy.Wrap(transaction, (queued, values) =>
                queued.Name == nameof(ITransaction.ExecuteAsync) ? Lost(queued, transaction, values, sends) : InterceptingProxy.Proceed),
            IBatch batch => InterceptingProxy.Wrap(batch, (queued, values) =>
                typeof(Task).IsAssignableFrom(queued.ReturnType) ? Lost(queued, batch, values, sends) : InterceptingProxy.Proceed),
            _ => throw new NotSupportedException(method.Name),
        };
    }

    // Null while the connection is up, else whether the server still runs the command.
    private bool? Next()
    {
        if (_phase == Phase.Up)
        {
            return null;
        }

        var sends = _phase == Phase.LosesAnswer;
        _phase = Phase.Down;
        return sends;
    }
}
