namespace UiPath.Caching;

internal static class TaskObservation
{
    /// <summary>Observes the failure of a task nothing awaits; a settled one costs nothing.</summary>
    public static void Forget(this Task task)
    {
        if (task.IsCompleted)
        {
            _ = task.Exception;
            return;
        }

        _ = task.ContinueWith(
            static failed => _ = failed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    /// <summary>Hands a client task to a <see cref="ValueTask{TResult}"/> callback without an async state machine around it.</summary>
    public static ValueTask<TResult> AsValueTask<TResult>(this Task<TResult> task) => new(task);
}
