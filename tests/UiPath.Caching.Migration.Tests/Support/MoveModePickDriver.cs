namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Runs a mode pick on a clock the test moves: it fires each pause in turn, and never the bound of a command. A pick that ends with the key move refreshes its entry from then on, and the first wait of that refresh can count as one more pause.</summary>
internal static class MoveModePickDriver
{
    /// <summary>How long the pick waits for one answer.</summary>
    public static readonly TimeSpan ReplyBound = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    public static async Task<MoveModePick> PickAsync(MoveModePickOptions options, ManualTimeProvider clock, CancellationToken cancellationToken)
    {
        var pick = MoveModePick.StartAsync(options, cancellationToken);
        await DriveAsync(pick, clock, cancellationToken);
        return await pick;
    }

    public static async Task DriveAsync(Task pick, ManualTimeProvider clock, CancellationToken cancellationToken)
    {
        while (await NextPauseAsync(pick, clock, cancellationToken) is { } pause)
        {
            clock.Advance(pause);
        }
    }

    /// <summary>The length of the next pause; null once the pick has ended.</summary>
    public static async Task<TimeSpan?> NextPauseAsync(Task pick, ManualTimeProvider clock, CancellationToken cancellationToken)
    {
        while (true)
        {
            using var ended = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var next = clock.NextTimerAsync(ended.Token).AsTask();
            await Task.WhenAny(pick, next).WaitAsync(Wait, cancellationToken);
            if (!next.IsCompleted)
            {
                await ended.CancelAsync();
                return null;
            }

            var due = await next;
            if (due != ReplyBound)
            {
                return due;
            }
        }
    }
}
