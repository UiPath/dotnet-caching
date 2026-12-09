using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The streams of each instance move group, which the leader retires on their drained side before the close.</summary>
/// <param name="StreamsOf">The stream keys of a group's caches, under the connection prefix of each instance.</param>
/// <param name="DepartedNodes">The nodes whose entry left or went stale, whose groups the retire destroys first; null when none can be judged.</param>
/// <param name="Hold">The hold the stream maintainers ask, told which groups departed.</param>
internal sealed record InstanceStreamParts(
    Func<string, IReadOnlyList<string>> StreamsOf,
    Func<CancellationToken, Task<IReadOnlyCollection<string>?>>? DepartedNodes = null,
    StreamMoveHold? Hold = null);
