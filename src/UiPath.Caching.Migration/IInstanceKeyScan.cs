using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A capability of an instance move runtime: the keys a cache holds on one instance, which the cache's Clear deletes one by one.</summary>
internal interface IInstanceKeyScan
{
    /// <summary>The logical names of the string keys the cache alone owns on <paramref name="side"/>, each primary scanned once.</summary>
    IAsyncEnumerable<string> KeysAsync(string group, string cacheId, RecordSide side, CancellationToken cancellationToken);
}
