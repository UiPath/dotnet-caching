namespace UiPath.Caching.Migration;

/// <summary>What the router's stack says about the stream maintainer it runs on a named destination, from its options alone: whether it is registered, and the scan pattern written for it.</summary>
/// <param name="Registered">Whether the stack registers the maintainer.</param>
/// <param name="SearchPattern">The scan pattern written in the stack's options; null for none.</param>
/// <param name="Owns">Whether a scanned stream key is one the maintainer may touch; null for none.</param>
/// <param name="Validate">The checks the maintainer makes of its scan pattern and key strategy when it is built, for the router to run before it holds any stream; null when no maintainer is registered.</param>
/// <param name="ResetSelection">Forgets the kept answer of <paramref name="Selected"/>, so a start attempt asks afresh.</param>
/// <param name="Selected">Whether the stack's topic factory selects Redis Streams, asked only when the library starts, as it builds the stack's formatters; null for yes.</param>
internal sealed record StackMaintainerFacts(bool Registered, string? SearchPattern, Func<string, bool>? Owns = null, Func<CancellationToken, Task>? Validate = null, Func<bool>? Selected = null, Action? ResetSelection = null)
{
    /// <summary>Whether the stack publishes over streams, so that a maintainer of its own has streams to look after. Kept by the selection it reads from, once per start attempt.</summary>
    public bool IsSelected => Selected?.Invoke() ?? true;

    /// <summary>Begins a start attempt: the transport is asked of the topic factory afresh, and once.</summary>
    public void BeginAttempt() => ResetSelection?.Invoke();
}
