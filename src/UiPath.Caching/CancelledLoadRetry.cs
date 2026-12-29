namespace UiPath.Caching;

/// <summary>Whether a caller that only waited for a shared load loads again because the load ended cancelled, and how often it already has. The rule of every shared load, the library's and the router's.</summary>
internal readonly struct CancelledLoadRetry
{
    // A cancellation can also be the generator's own timeout: without a limit, callers whose generators all time out would wait one behind the other.
    private const int Limit = 2;

    private readonly int _taken;

    private CancelledLoadRetry(int taken) => _taken = taken;

    /// <summary>True for a cancellation that the caller's own <paramref name="token"/> did not ask for: without a limit when <paramref name="leader"/>, the token of the caller that ran the load, is known to be cancelled, and otherwise up to the limit. One whose inner exception is a <see cref="TimeoutException"/>, as <c>HttpClient</c> throws on its timeout, is a failure and is shared.</summary>
    public bool Allows(Exception failure, CancellationToken token, CancellationToken leader = default) =>
        failure is OperationCanceledException
        && !token.IsCancellationRequested
        && (leader.IsCancellationRequested || (_taken < Limit && failure.InnerException is not TimeoutException));

    /// <summary>The count once the caller loads again.</summary>
    public CancelledLoadRetry Next() => new(_taken + 1);

    /// <summary>As <see cref="Next"/>, not counting a load whose <paramref name="leader"/> is known to be cancelled.</summary>
    public CancelledLoadRetry NextAfter(CancellationToken leader) => leader.IsCancellationRequested ? this : Next();
}
