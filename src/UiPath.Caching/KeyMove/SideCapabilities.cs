using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>What one side of a move can do, as probed on each of its masters; each side picks script or fallback alone.</summary>
/// <param name="Masters">Every primary the side's view reaches, each probed alone: one older or restricted master decides for the side.</param>
/// <param name="SlotEnforced">A cross-slot two-key script is refused, so the side uses per-slot records and the tag table whatever its server type says.</param>
/// <param name="Denied">Command refusals reported for the operator, each as <c>command@endpoint</c>.</param>
/// <param name="Unreachable">Primaries the view lists that were not connected; each is a failure, never dropped from the probe or the scan.</param>
internal sealed record SideCapabilities(
    IReadOnlyList<MasterCapabilities> Masters,
    ScanMode Scan,
    bool SlotEnforced,
    IReadOnlyList<string> Denied,
    IReadOnlyList<EndPoint> Unreachable)
{
    /// <summary>Every scan unit accepts the TYPE filter.</summary>
    public bool TypedScan { get; init; }

    /// <summary>Every master answers <c>TYPE</c> for classifying keys after an untyped scan.</summary>
    public bool KeyType => Masters.All(static m => m.KeyType);

    /// <summary>Every master can read an absolute key expiration deadline with <c>PEXPIRETIME</c> or <c>EXPIRETIME</c>.</summary>
    public bool AbsoluteDeadline => Masters.All(static m => m.PExpireTime || m.ExpireTime);

    /// <summary>Every master can read and set a key's remaining lifetime with <c>PTTL</c> and <c>PEXPIRE</c>.</summary>
    public bool RelativeDeadline => Masters.All(static m => m.PTtl && m.PExpire);

    /// <summary>Every master can enumerate hash fields with <c>HSCAN</c>.</summary>
    public bool HashScan => Masters.All(static m => m.HashScan);

    /// <summary>Every master accepts the hash field expiration commands used by the probe.</summary>
    public bool HashFieldTtl => Masters.All(static m => m.HashFieldTtl);

    /// <summary>Every master accepts <c>XADD</c> and <c>XREADGROUP</c>.</summary>
    public bool Streams => Masters.All(static m => m.Streams);

    /// <summary>Every master has Redis append-only file persistence enabled, as required by the T3 durability preflight.</summary>
    public bool AppendOnlyPersistence => Masters.All(static m => m.AppendOnlyPersistence == true);

    /// <summary>The side's routed subscriber accepted <c>PUBLISH</c> and <c>SUBSCRIBE</c> on the probe channel.</summary>
    public bool PubSub { get; init; }

    /// <summary>The side's routed subscriber accepted <c>SPUBLISH</c> on the probe channel.</summary>
    public bool ShardedPublish { get; init; }

    /// <summary>Primaries whose probe keys could not be deleted; the keys carry an expiry and go on their own, which <see cref="Notes"/> reports.</summary>
    public IReadOnlyList<EndPoint> Uncleaned { get; init; } = [];

    /// <summary>The oldest master's version.</summary>
    public Version Version => Masters.Min(static m => m.Version)!;

    /// <summary>Every master runs checked scripts atomically.</summary>
    public bool Scripts => Masters.Count > 0 && Masters.All(static m => m.CheckedScripts);

    /// <summary>Every master supports the full watched fallback, including expiry aborts.</summary>
    public bool WatchedTransactions => Masters.Count > 0 && Masters.All(static m => m.FallbackAllowed && m.Transactions);

    /// <summary>Every master confirmed a probe write with WAIT.</summary>
    public bool Wait => Masters.All(static m => m.Wait);

    /// <summary>The fewest replicas of any master; null when one refused ROLE.</summary>
    public int? Replicas => Masters.Any(static m => m.Replicas is null) ? null : Masters.Min(static m => m.Replicas);

    /// <summary>The first policy that can evict control records; else null when any master did not tell; else the shared value.</summary>
    public string? EvictionPolicy
    {
        get
        {
            var evicting = Masters.FirstOrDefault(static m => m.EvictionSafe == false)?.EvictionPolicy;
            if (evicting is not null)
            {
                return evicting;
            }

            if (Masters.Any(static m => m.EvictionPolicy is null) || Masters.Count == 0)
            {
                return null;
            }

            return Masters[0].EvictionPolicy;
        }
    }

    /// <summary>Reports preflight failures with the server side that failed.</summary>
    /// <remarks>WAIT and the commands that can prove it are optional for the default tier.</remarks>
    public static IReadOnlyList<string> Gate(SideCapabilities source, SideCapabilities destination) =>
        [.. source.Failures("src"), .. destination.Failures("dst")];

    /// <summary>Every reason this side fails the gate, named by side.</summary>
    /// <remarks>A side that does not use scripts (any master lacks them) takes the fallback on every master, so each needs it, not only the one without scripts.</remarks>
    public IEnumerable<string> Failures(string side)
    {
        foreach (var endpoint in Unreachable)
        {
            yield return $"{side}: {endpoint} unreachable";
        }

        var scripts = Scripts;
        foreach (var master in Masters)
        {
            var needsFallback = !scripts && !(master.FallbackAllowed && master.Transactions);
            var refusals = needsFallback || !master.Hashes || !master.ContractMetadata ? CommandRefusals(master) : string.Empty;
            foreach (var failure in master.Failures(side, refusals))
            {
                yield return failure;
            }

            if (needsFallback && master.CheckedScripts)
            {
                yield return $"{side}: {master.EndPoint} cannot run the fallback (watched transactions on Redis {MoveScripts.FallbackMinimum} or later), and the side needs it because scripts were not verified on every master{refusals}";
            }
        }

        if (Scan == ScanMode.None)
        {
            yield return $"{side}: the scan probe failed";
        }
        else if (!TypedScan && !KeyType)
        {
            yield return $"{side}: neither SCAN TYPE nor TYPE answered on every primary";
        }
    }

    /// <summary>What the operator should know about this side without it failing the gate.</summary>
    public IEnumerable<string> Notes(string side)
    {
        foreach (var master in Masters)
        {
            if (master.Scripts && !master.ScriptAtomic)
            {
                yield return $"{side}: {master.EndPoint} did not verify atomic scripts";
            }

            foreach (var note in master.WaitNotes(side))
            {
                yield return note;
            }
        }

        foreach (var unavailable in Denied.Where(entry => entry.StartsWith(SideProbe.AtomicTransport, StringComparison.Ordinal) ||
            entry.StartsWith(SideProbe.AtomicPeerConnection, StringComparison.Ordinal) || entry.StartsWith(SideProbe.AtomicOverlap, StringComparison.Ordinal)))
        {
            yield return $"{side}: {unavailable}";
        }

        if (Masters.Any(static m => m.NeedsAdmin))
        {
            yield return $"{side}: a WAIT proof needs allowAdmin on the move connection";
        }

        if (Scan == ScanMode.Incomplete)
        {
            yield return $"{side}: scan probe incomplete; the move's first scan traverses fully";
        }

        foreach (var endpoint in Uncleaned)
        {
            yield return $"{side}: {endpoint} could not delete its probe keys; they expire on their own within a minute";
        }

        if (Masters.Any(static m => m.EvictionPolicy is null))
        {
            yield return $"{side}: eviction policy unknown, needs an eviction-policy attestation";
        }
    }

    /// <summary>The move scripts for this side: scripts when every master runs them, the fallback otherwise.</summary>
    public MoveScripts MoveScriptsOn(IDatabase database, string side) => new(database, UseScripts(side), Version, allowFallback: false);

    /// <summary>Runs checked effects using this side's selected write path and the group's durable state store.</summary>
    public CheckedMove CheckedMovesOn(
        IDatabase database,
        StateStore store,
        RecordSide side,
        Action<KeyMoveAlert> alert,
        TimeProvider time,
        TimeSpan longestRetryWindow)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(longestRetryWindow, TimeSpan.Zero);
        if (store.Journal is null)
        {
            throw new InvalidOperationException("Checked instance moves need a data-side contract journal.");
        }

        return new CheckedMove(MoveScriptsOn(database, Label(side)), store, side, alert, time, checked((long)Math.Ceiling(longestRetryWindow.TotalMilliseconds)));
    }

    /// <summary>Reads one typed page from a primary. The database and keys use physical names, with any connector prefix already applied.</summary>
    public Task<SideScanPage> ScanPageAsync(IServer primary, IDatabase raw, MoveScan scan, string cursor, int count, CancellationToken cancellationToken) =>
        SideScan.PageAsync(primary, raw, scan, cursor, count, TypedScan, cancellationToken);

    internal static string Label(RecordSide side) => side == RecordSide.Src ? "src" : "dst";

    /// <summary>Selects the verified write path or refuses a side that has neither.</summary>
    internal bool UseScripts(string side)
    {
        var scripts = Scripts;
        if ((!scripts && !WatchedTransactions) || Masters.Any(static master => !master.ContractMetadata))
        {
            var failures = string.Join("; ", Failures(side));
            throw new NotSupportedException(failures.Length == 0 ? $"{side}: no verified write path" : failures);
        }

        return scripts;
    }

    private string CommandRefusals(MasterCapabilities master)
    {
        var suffix = $"@{master.EndPoint}";
        var commands = string.Join(", ", Denied.Where(d => d.EndsWith(suffix, StringComparison.Ordinal)));
        return commands.Length == 0 ? string.Empty : $" ({commands})";
    }
}
