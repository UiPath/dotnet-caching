using System.Diagnostics;

namespace UiPath.Caching;
internal static class DisposedExtensions
{
    extension(IDisposable disposable)
    {
        [StackTraceHidden, DebuggerStepThrough]
        public void ThrowIfDisposed([DoesNotReturnIf(true)] bool condition)
        {
            ObjectDisposedException.ThrowIf(condition, disposable);
        }
    }
}
