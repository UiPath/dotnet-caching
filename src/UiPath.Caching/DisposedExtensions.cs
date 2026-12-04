using System.Diagnostics;

namespace UiPath.Caching;
internal static class DisposedExtensions
{
    [StackTraceHidden, DebuggerStepThrough]
    public static void ThrowIfDisposed(this IDisposable disposable, [DoesNotReturnIf(true)] bool condition)
    {
        ObjectDisposedException.ThrowIf(condition, disposable);
    }
}
