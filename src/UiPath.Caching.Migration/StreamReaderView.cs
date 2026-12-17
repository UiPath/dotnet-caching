namespace UiPath.Caching.Migration;

/// <param name="Groups">The live consumer groups on the application's stream keys that the check counts.</param>
/// <param name="GroupsAt">When the read of the groups began, on the router's clock.</param>
/// <param name="KeysAt">When the listing of the stream keys the groups were read from began; earlier than <paramref name="GroupsAt"/> by the time that listing took, and by as long as the keys were kept since.</param>
/// <param name="KeysRequest">The last <see cref="IStreamReaders.ListKeys"/> request made before the stream keys they were read from were listed.</param>
/// <param name="SinceRead">Each of the groups with how long before <paramref name="GroupsAt"/> a consumer of it last read, on any stream; negative for a read after it, which a listing that takes long finds.</param>
/// <param name="SinceOwnRead">The groups among them that read a stream that is the application's own (<see cref="StreamKey.Own"/>), each with its last read on such a stream.</param>
internal sealed record StreamReaderView(IReadOnlyCollection<string> Groups, long GroupsAt, long KeysAt, long KeysRequest, IReadOnlyDictionary<string, TimeSpan> SinceRead, IReadOnlyDictionary<string, TimeSpan> SinceOwnRead);
