namespace UiPath.Caching;

/// <summary>The answer of <c>TryGetAsync</c>, told from the entry the plain read of the hash returns.</summary>
internal static class HashSnapshots
{
    /// <summary>The answer of a call that is cancelled before it reads.</summary>
    public static ValueTask<SnapshotRead<IDictionary<string, T?>>> Cancelled<T>(CancellationToken token) =>
        ValueTask.FromCanceled<SnapshotRead<IDictionary<string, T?>>>(token);

    public static ValueTask<SnapshotRead<IDictionary<string, T?>>> OfAsync<T>(ValueTask<ICacheEntry<IDictionary<string, T?>>> read)
    {
        if (read.IsCompletedSuccessfully)
        {
            return new(Of(read.Result));
        }

        return AwaitedAsync(read);
    }

    private static async ValueTask<SnapshotRead<IDictionary<string, T?>>> AwaitedAsync<T>(ValueTask<ICacheEntry<IDictionary<string, T?>>> read) =>
        Of(await read.ConfigureAwait(false));

    private static SnapshotRead<IDictionary<string, T?>> Of<T>(ICacheEntry<IDictionary<string, T?>> entry) => entry switch
    {
        UnreadableEntry<IDictionary<string, T?>> or UndecodedEntry<IDictionary<string, T?>> => new(SnapshotOutcome.Unreadable, null),
        UnansweredEntry<IDictionary<string, T?>> => new(SnapshotOutcome.Failed, null),
        { Found: true } => new(SnapshotOutcome.Found, entry),
        _ => new(SnapshotOutcome.Absent, null),
    };
}
