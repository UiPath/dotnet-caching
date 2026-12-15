using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Lets one leader action per group run on this node: a driver step or a bootstrap, which share the node's lease token.</summary>
internal sealed class GroupGate
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _busy = new(StringComparer.Ordinal);

    public bool TryEnter(string group) => _busy.TryAdd(group, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

    /// <summary>Waits for the group's current action to end, for at most <paramref name="cap"/> on <paramref name="time"/>; false when the cap passes first.</summary>
    public async Task<bool> TryEnterAsync(string group, TimeSpan cap, TimeProvider time, CancellationToken cancellationToken)
    {
        if (TryEnter(group))
        {
            return true;
        }

        using var capped = new CancellationTokenSource(cap, time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, capped.Token);
        while (!TryEnter(group))
        {
            if (!_busy.TryGetValue(group, out var running))
            {
                continue;
            }

            try
            {
                await running.Task.WaitAsync(linked.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return false;
            }
        }

        return true;
    }

    public void Exit(string group)
    {
        if (_busy.TryRemove(group, out var running))
        {
            running.TrySetResult();
        }
    }
}
