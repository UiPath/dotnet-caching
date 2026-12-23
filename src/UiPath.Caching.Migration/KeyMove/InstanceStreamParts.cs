namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The streams of each instance move group, which the leader retires on their drained side before the close.</summary>
internal sealed record InstanceStreamParts(
    Func<string, IReadOnlyList<string>> StreamsOf,
    Func<CancellationToken, Task<DrainNodeList?>>? NodeList = null,
    StreamMoveHold? Hold = null,
    Action<Action<string>>? OnLeftCopied = null);
