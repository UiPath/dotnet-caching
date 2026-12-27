namespace UiPath.Caching.Redis;

internal sealed class SendTrace
{
    private int _sent;
    private int _answered;
    private int _committed;
    private int _faulted;

    /// <summary>The failure of an attempt that may have run, for the attempts that the pipeline would make after it.</summary>
    public Exception? Ambiguous { get; set; }

    /// <summary>Whether an attempt has been sent that is not proven to have failed before it left: one that was answered, or whose answer is unknown.</summary>
    public bool HasSend => Volatile.Read(ref _sent) > 0;

    public void MarkSent() => Interlocked.Increment(ref _sent);

    /// <summary>Claims the only send of a call whose attempts must not overlap: true for the one caller that finds none, false for every other while that send stands. A send later proven never to have run is released by the acknowledgement, which frees the claim.</summary>
    public bool TryClaimSend() => Interlocked.CompareExchange(ref _sent, 1, 0) == 0;

    public void MarkAnswered(bool result)
    {
        Interlocked.Increment(ref _answered);
        if (result)
        {
            Interlocked.Increment(ref _committed);
        }
    }

    /// <summary>A transaction that ran while a command in it failed: Redis applies the others, so the key may have changed although nothing was committed.</summary>
    public void MarkRanWithFault()
    {
        Interlocked.Increment(ref _faulted);
        MarkAnswered(false);
    }

    /// <summary>A command whose answer says whether it applied. It is started inside the accounting, so a start that throws is judged as a failed send is.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<bool> AcknowledgeAsync<TState>(TState state, Func<TState, Task<bool>> start)
    {
        bool result;
        try
        {
            result = await start(state).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.NeverRan(ex))
        {
            // The client never wrote the command or the server refused it: this attempt was not sent after all, so it cannot leave the outcome unknown.
            Interlocked.Decrement(ref _sent);
            throw;
        }

        MarkAnswered(result);
        return result;
    }

    /// <summary>A script whose reply says whether it applied, as <paramref name="held"/>. What proves the script never ran (a refused EVAL, or a command never written to a socket) is a send that did not happen after all and is thrown for the caller's retry; any other failure leaves the send unanswered, so the outcome stays unknown.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<bool> AcknowledgeScriptAsync<TState>(TState state, Func<TState, Task<RedisResult>> start, long held)
    {
        RedisResult reply;
        try
        {
            reply = await start(state).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.NeverRan(ex))
        {
            Interlocked.Decrement(ref _sent);
            throw;
        }

        var applied = (long)reply == held;
        MarkAnswered(applied);
        return applied;
    }

    /// <summary>A command whose answer only says that it ran, as a delete's does whether or not the key existed: any answer commits.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<bool> AcknowledgeRanAsync<TState>(TState state, Func<TState, Task> start)
    {
        try
        {
            await start(state).ConfigureAwait(false);
        }
        catch (Exception ex) when (RedisUtils.NeverRan(ex))
        {
            Interlocked.Decrement(ref _sent);
            throw;
        }

        MarkAnswered(true);
        return true;
    }

    /// <summary>Committed when any attempt was answered true, otherwise unknown while any send is unanswered or a transaction ran with a failed command (the key may have changed), otherwise failed: the server answered and applied nothing.</summary>
    public StoreOutcome Outcome()
    {
        var committed = Volatile.Read(ref _committed);
        var answered = Volatile.Read(ref _answered);
        var sent = Volatile.Read(ref _sent);
        if (committed > 0)
        {
            return StoreOutcome.Committed;
        }

        if (sent == 0)
        {
            return StoreOutcome.NotSent;
        }

        return answered < sent || Volatile.Read(ref _faulted) > 0 ? StoreOutcome.Unknown : StoreOutcome.Failed;
    }

    /// <summary>Only what proves the command never reached a socket; a status of unknown is ambiguous and stays a send.</summary>
    internal static bool NeverWritten(Exception ex) =>
        ex is RedisConnectionException connection ? NeverWritten(connection) : ex is RedisTimeoutException { Commandstatus: CommandStatus.WaitingToBeSent };

    private static bool NeverWritten(RedisConnectionException ex) =>
        ex.CommandStatus == CommandStatus.WaitingToBeSent
        || ex.Message.StartsWith("No connection is active/available", StringComparison.Ordinal);
}
