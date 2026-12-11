using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>The deletes of a cache's other versions that did not commit: each version has a worker of its own that sends them again until the cache's entry life ends, and sweeps the version instead once more than <see cref="InvalidationRetrier.MaxKeys"/> keys wait.</summary>
/// <param name="delete">Sends the delete of a key to a version again; true once it committed.</param>
/// <param name="sweep">Deletes every key of a version; true once it ran.</param>
internal sealed class VersionDeleteRetries(RouterCore core, TimeSpan life, Func<string, string, ValueTask<bool>> delete, Func<string, ValueTask<bool>> sweep)
{
    private readonly ConcurrentDictionary<string, InvalidationRetrier> _workers = new(StringComparer.Ordinal);

    /// <summary>The entry life a retry is bound to: the cache's default life, and never less than its pending window.</summary>
    public static TimeSpan LifeOf(TimeSpan? defaultExpiry, TimeSpan pendingWindow) => defaultExpiry is { } life && life > pendingWindow ? life : pendingWindow;

    /// <summary>A delete that did not commit on another version, of a string or a hash cache: counted, logged throttled, and handed to that version's worker.</summary>
    public static void Failed(RouterCore core, VersionDeleteRetries? retries, string cache, string group, string version, string key, Route route)
    {
        RouterTelemetry.CountMove(RouterTelemetry.KeyMoveVersionDeleteFailed, cache, group);
        core.LogVersionDeleteFailed(cache, version);
        retries?.Report(version, key, route);
    }

    /// <summary>Sends a delete to a version again through that version's client; a version that left the union since the failure has no key left to delete.</summary>
    /// <param name="clients">The clients of the other versions; null while the library is not up.</param>
    /// <param name="remove">The delete of the client type, a static lambda so the call makes no delegate.</param>
    public static async ValueTask<bool> SendAgainAsync<TClient>(VersionClients<TClient>? clients, VersionUnion versions, string version, string key, Func<TClient, string, CancellationToken, ValueTask<WriteResult>> remove, CancellationToken stopToken)
        where TClient : class
    {
        if (clients is null)
        {
            return false;
        }

        if (Array.IndexOf(versions.Others, version) < 0)
        {
            return true;
        }

        return (await remove(clients.For(version), key, stopToken).ConfigureAwait(false)).Outcome == WriteOutcome.Committed;
    }

    public static async ValueTask<bool> RetrySourceAsync(RouterCore core, GroupCutover? cutover, VersionUnion versions, VersionedRedisKeys? keys, string version, string key) =>
        Array.IndexOf(versions.Others, version) < 0
        || (await core.DeleteSourceVersionAsync(cutover, keys, version, key, null, core.StopToken).ConfigureAwait(false)).Outcome == WriteOutcome.Committed;

    /// <summary>Deletes every key of a version once more than <see cref="InvalidationRetrier.MaxKeys"/> of its deletes wait; a cache with no versioned keys has nothing to sweep.</summary>
    public static async ValueTask<bool> SweepAsync(VersionedRedisKeys? keys, IVersionSweep? sweep, string version, string cache, CancellationToken stopToken)
    {
        if (keys is not null)
        {
            await keys.SweepAsync(sweep, [version], cache, stopToken).ConfigureAwait(false);
        }

        return true;
    }

    public void Report(string version, string key, Route route) => Of(version).ReportKey(key, route);

    /// <summary>The worker of a version; null until a delete of it failed.</summary>
    public InvalidationRetrier? For(string version) => _workers.TryGetValue(version, out var worker) ? worker : null;

    /// <summary>At stop: one pass over what waits, best effort.</summary>
    public Task FlushAsync() => _workers.IsEmpty ? Task.CompletedTask : Task.WhenAll(_workers.Values.Select(w => w.FlushAsync()));

    // Two racing reports may each build a worker, but GetOrAdd hands both the one it stored, and a worker starts nothing before its first report.
    private InvalidationRetrier Of(string version) =>
        _workers.GetOrAdd(version, v => new InvalidationRetrier(core, life, key => delete(v, key), () => sweep(v), static _ => { }));
}
