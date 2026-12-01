namespace UiPath.Caching.Migration.Tests.Support;

internal sealed class TestSignal
{
    private readonly object _gate = new();
    private TaskCompletionSource? _next;

    public void Pulse()
    {
        TaskCompletionSource? previous;
        lock (_gate)
        {
            previous = _next;
            _next = null;
        }

        previous?.TrySetResult();
    }

    public async Task UntilAsync(Func<bool> condition, string conditionExpression, CancellationToken token)
    {
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(token);
        try
        {
            await WaitForConditionAsync(condition, waiting.Token).WaitAsync(TimeSpan.FromSeconds(30), token);
        }
        catch (TimeoutException)
        {
            await waiting.CancelAsync();
            throw new Xunit.Sdk.XunitException($"Condition was not met within 30 seconds: {conditionExpression}");
        }
    }

    private async Task WaitForConditionAsync(Func<bool> condition, CancellationToken token)
    {
        while (true)
        {
            // Subscribe before checking the condition so a concurrent pulse cannot be lost.
            Task next;
            lock (_gate)
            {
                next = (_next ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
            }

            if (condition())
            {
                return;
            }

            await next.WaitAsync(token);
        }
    }
}
