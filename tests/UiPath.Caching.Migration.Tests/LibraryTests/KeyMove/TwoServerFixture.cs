namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Two independent servers for the tests of an instance move: the old one (Src) and the new one (Dst). Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST (for example <c>127.0.0.1:16492</c> and <c>127.0.0.1:16491</c>); without them the tests skip.</summary>
public sealed class TwoServerFixture
{
    public static string? Src => Environment.GetEnvironmentVariable("TWO_SERVER_SRC");

    public static string? Dst => Environment.GetEnvironmentVariable("TWO_SERVER_DST");

    /// <summary>The replicas each of the two servers has, from TWO_SERVER_REPLICAS; 0 when not set.</summary>
    public static string Replicas => Environment.GetEnvironmentVariable("TWO_SERVER_REPLICAS") ?? "0";

    /// <summary>The WAIT timeout of the replica probes: one that no replica answers lasts all of it on the server's clock. Null keeps the library's when the servers have replicas.</summary>
    public static TimeSpan? ReplicaProbeWait => Replicas == "0" ? TimeSpan.FromMilliseconds(1) : null;

    /// <summary>A master with a replica, from MOVE_SIDES_MASTER; null when not set.</summary>
    public static string? SrcWithReplica => Environment.GetEnvironmentVariable("MOVE_SIDES_MASTER");

    /// <summary>Whether the kits of this fixture prove their writes by the mark in the place of the replication id; TWO_SERVER_MARK=1 runs every two-server test so.</summary>
    public bool Marked { get; private init; } = Environment.GetEnvironmentVariable("TWO_SERVER_MARK") == "1";

    public bool Enabled { get; } =
        string.Equals(Environment.GetEnvironmentVariable("RUN_REDIS_INTEGRATION_TESTS"), "1", StringComparison.Ordinal) && Src is not null && Dst is not null;

    public static TwoServerFixture ByMark() => new() { Marked = true };

    internal static RouterBuilder WithReplicaProbeWait(RouterBuilder router)
    {
        router.ReplicaProbeWait = ReplicaProbeWait;
        return router;
    }
}
