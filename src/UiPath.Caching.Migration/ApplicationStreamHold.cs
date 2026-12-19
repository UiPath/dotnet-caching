using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The hold of a move's streams as the application's own maintainer sees it: it holds only while the application's connection is one the move reads or writes, so a maintainer on a server the move never touches still cleans up there.</summary>
internal sealed class ApplicationStreamHold(IStreamGroupHold inner, Func<bool> servesMove, Func<Task>? settle = null) : IStreamGroupHold
{
    public bool ServesMove => servesMove();

    /// <summary>Renews the proof about the servers for the pass that starts: a bounded probe awaited here, so the pass sees an answer made now and not one left from before its interval. A probe that fails leaves the hold on.</summary>
    public async ValueTask BeginPassAsync(CancellationToken cancellationToken)
    {
        try
        {
            await SettleAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            // The match fails closed by itself.
        }
    }

    public bool Holds(string stream, string group) => servesMove() && inner.Holds(stream, group);

    public bool HoldsStream(string stream) => servesMove() && inner.HoldsStream(stream);

    /// <summary>Completes once the answer of <see cref="ServesMove"/> rests on a probe of the servers made after this call, which a test awaits to read the answer and not its fail-closed start.</summary>
    internal Task SettleAsync() => settle?.Invoke() ?? Task.CompletedTask;
}
