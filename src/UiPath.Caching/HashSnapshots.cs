namespace UiPath.Caching;

/// <summary>The answer of <c>TryGetAsync</c>, told from the entry the plain read of the hash returns.</summary>
internal static class HashSnapshots
{
    public static ValueTask<SnapshotRead<IDictionary<string, T?>>> OfAsync<T>(ValueTask<ICacheEntry<IDictionary<string, T?>>> read) =>
        read.IsCompletedSuccessfully ? new(Of(read.Result)) : AwaitedAsync(read);

    private static async ValueTask<SnapshotRead<IDictionary<string, T?>>> AwaitedAsync<T>(ValueTask<ICacheEntry<IDictionary<string, T?>>> read) =>
        Of(await read.ConfigureAwait(false));

    private static SnapshotRead<IDictionary<string, T?>> Of<T>(ICacheEntry<IDictionary<string, T?>> entry) => entry switch
    {
        UnreadableEntry<IDictionary<string, T?>> => new(SnapshotOutcome.Unreadable, null),
        UnansweredEntry<IDictionary<string, T?>> => new(SnapshotOutcome.Failed, null),
        { Found: true } => new(SnapshotOutcome.Found, entry),
        _ => new(SnapshotOutcome.Absent, null),
    };
}
