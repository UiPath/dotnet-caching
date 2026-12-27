namespace UiPath.Caching.Tests.Policies;

/// <summary>A callback that ignores its token and stays pending until the test ends it.</summary>
internal sealed class HeldCall
{
    private readonly TaskCompletionSource<int> _end = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _calls;

    public int Calls => Volatile.Read(ref _calls);

    /// <summary>Ends once the callback ran; Polly starts the probe of a circuit on another thread.</summary>
    public Task Entered => _entered.Task;

    public CancellationToken Token { get; private set; }

    public ValueTask<int> RunAsync(CancellationToken token)
    {
        Interlocked.Increment(ref _calls);
        Token = token;
        _entered.TrySetResult();
        return new ValueTask<int>(_end.Task);
    }

    public void Succeed(int value) => _end.TrySetResult(value);

    public void Fail(Exception error) => _end.TrySetException(error);
}
