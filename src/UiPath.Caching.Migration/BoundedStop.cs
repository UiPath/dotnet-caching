namespace UiPath.Caching.Migration;

/// <summary>A bound on a step that may ignore its cancellation token.</summary>
internal static class BoundedStop
{
    /// <summary>True when the task completed in time; otherwise false, with the task left running and its failure observed.</summary>
    public static async Task<bool> CompletesAsync(Task task, TimeSpan bound, TimeProvider clock)
    {
        if (task.IsCompleted)
        {
            await task.ConfigureAwait(false);
            return true;
        }

        using var timer = new CancellationTokenSource();
        var delay = Task.Delay(bound, clock, timer.Token);
        if (await Task.WhenAny(task, delay).ConfigureAwait(false) == delay)
        {
            task.Forget();
            return false;
        }

        await timer.CancelAsync().ConfigureAwait(false);
        await task.ConfigureAwait(false);
        return true;
    }
}
