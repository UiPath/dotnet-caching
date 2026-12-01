namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Runs blocking cache calls on threads of their own, so a test can move the fake clock while they wait.</summary>
public abstract class BlockingCallTestBase : RouterTestBase
{
    /// <summary>Waits for a signal the calls should give, and fails with the calls' own outcome when they end first.</summary>
    internal static async Task SignalledAsync(Task signal, params Task[] calls)
    {
        await Task.WhenAny(calls.Append(signal));
        if (!signal.IsCompleted)
        {
            await calls.First(c => c.IsCompleted);
            Assert.Fail("A call ended before the signal.");
        }
    }

    /// <summary>Runs a blocking call on a thread of its own, so the test can move the clock while it waits.</summary>
    internal Task<TResult> OnOwnThread<TResult>(Func<TResult> call)
    {
        var done = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            try
            {
                done.SetResult(call());
            }
            catch (Exception ex)
            {
                done.SetException(ex);
            }

            Changes.Pulse();
        })
        {
            IsBackground = true,
        };
        thread.Start();
        return done.Task;
    }

    internal async Task<TResult> AwaitAsync<TResult>(Task<TResult> call)
    {
        await UntilAsync(() => call.IsCompleted);
        return await call;
    }

    internal async Task AwaitThrowsAsync<TException>(Task call)
        where TException : Exception
    {
        await UntilAsync(() => call.IsCompleted);
        await FluentActions.Awaiting(() => call).Should().ThrowAsync<TException>();
    }
}
