namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A flag a test sets and the router reads on its next poll.</summary>
internal sealed class TestFlag(bool initial = false)
{
    private volatile bool _value = initial;
    private volatile bool _fails;
    private int _reads;

    public bool Value
    {
        get => _value;
        set => _value = value;
    }

    public bool Fails
    {
        get => _fails;
        set => _fails = value;
    }

    public int Reads => Volatile.Read(ref _reads);

    public static ValueTask<bool> On(CancellationToken cancellationToken) => ValueTask.FromResult(true);

    public static ValueTask<bool> Off(CancellationToken cancellationToken) => ValueTask.FromResult(false);

    public ValueTask<bool> ReadAsync(CancellationToken cancellationToken)
    {
        Interlocked.Increment(ref _reads);
        return _fails ? throw new InvalidOperationException("setting down") : ValueTask.FromResult(_value);
    }
}
