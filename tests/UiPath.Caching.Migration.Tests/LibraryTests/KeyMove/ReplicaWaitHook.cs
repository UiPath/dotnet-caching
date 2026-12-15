using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A replica wait a test answers itself; the connection never changes.
internal sealed class ReplicaWaitHook(Func<RecordSide, RedisKey, CancellationToken, Task<bool>> confirm, Func<RecordSide, bool>? failing = null) : IReplicaWait
{
    public bool KnownFailing(RecordSide side) => failing?.Invoke(side) ?? false;

    public long Mark(RecordSide side) => 0;

    public Task<bool> ConfirmAsync(RecordSide side, RedisKey key, long mark, CancellationToken cancellationToken) => confirm(side, key, cancellationToken);
}
