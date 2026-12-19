namespace UiPath.Caching.Broadcast.Redis;

/// <summary>Tells the stream maintainer which streams and consumer groups it must leave alone.</summary>
internal interface IStreamGroupHold
{
    bool Holds(string stream, string group);

    bool HoldsStream(string stream);

    /// <summary>Awaited by the maintainer at the start of each pass it makes, before it takes its lock, so a slow probe cannot outlast the lease, and before it reads a stream, so a hold that rests on a cached fact can renew it for the pass. It must be bounded and must not throw; the default has nothing to renew.</summary>
    ValueTask BeginPassAsync(CancellationToken cancellationToken) => default;
}
