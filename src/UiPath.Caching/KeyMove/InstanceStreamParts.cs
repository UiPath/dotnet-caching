using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The streams of each instance move group, which the leader retires on their drained side before the close.</summary>
internal sealed record InstanceStreamParts(
    Func<string, IReadOnlyList<string>> StreamsOf,
    Func<CancellationToken, Task<IReadOnlyCollection<string>?>>? DepartedNodes = null,
    StreamMoveHold? Hold = null);
