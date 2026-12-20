using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>An allowed-keys record store held in memory, for tests that run no server: it holds one record per group, or none.</summary>
internal sealed class FakeAllowedKeyRecords : IInstanceAllowedKeyRecords
{
    private readonly Dictionary<string, InstanceAllowedKeys> _records = [with(StringComparer.Ordinal)];

    public int Reads { get; private set; }

    public int Deletes { get; private set; }

    public Exception? ReadFailure { get; init; }

    public bool WriteResult { get; init; } = true;

    /// <summary>A store whose record for the group is the empty sets, as a start with no allowed key writes.</summary>
    public static FakeAllowedKeyRecords Empty(string group) => new FakeAllowedKeyRecords().With(group, ("v1:", "v1:"));

    public FakeAllowedKeyRecords With(string group, (string Source, string Destination) keys, long moveId = 1)
    {
        _records[group] = InstanceAllowedKeys.FromEncoded(moveId, keys, Key(group));
        return this;
    }

    public RedisKey Key(string group) => $"mg:{{{group}}}:allowed";

    public Task<InstanceAllowedKeys?> ReadAsync(string group, CancellationToken cancellationToken)
    {
        Reads++;
        if (ReadFailure is not null)
        {
            return Task.FromException<InstanceAllowedKeys?>(ReadFailure);
        }

        return Task.FromResult(_records.GetValueOrDefault(group));
    }

    public Task<bool> WriteAsync(string group, long moveId, (string Source, string Destination) keys, CancellationToken cancellationToken)
    {
        if (!WriteResult)
        {
            return Task.FromResult(false);
        }

        With(group, keys, moveId);
        return Task.FromResult(true);
    }

    public Task DeleteAsync(string group, CancellationToken cancellationToken)
    {
        Deletes++;
        _records.Remove(group);
        return Task.CompletedTask;
    }
}
