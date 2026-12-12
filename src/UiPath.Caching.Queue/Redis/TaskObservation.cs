namespace UiPath.Caching.Redis;

internal static class TaskObservation
{
    extension(Task task)
    {
        /// <summary>Observes the failure of a task nothing awaits.</summary>
        public void Forget() =>
            _ = task.ContinueWith(
                static failed => _ = failed.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
    }

    extension<TResult>(Task<TResult> task)
    {
        /// <summary>Hands a client task to a <see cref="ValueTask{TResult}"/> callback without an async state machine around it.</summary>
        public ValueTask<TResult> AsValueTask() => new(task);
    }
}
