using System.Runtime.ExceptionServices;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Reads <c>INFO</c> of every primary and replica, turns it into CPU and lag, and runs the memory rules, once per interval.</summary>
internal sealed class RedisInfoWatch
{
    // The most INFO calls one reading has in flight.
    private const int MaxConcurrentReads = 4;

    // What the message of a replica's refusal says before it names the replica: a permission error, a command the server does not run (disabled, renamed, unknown), or another lasting refusal.
    private const string AclMarker = "INFO is denied by the ACL on ";
    private const string UnavailableMarker = "INFO cannot be run on ";
    private const string RefusedMarker = "INFO is refused on ";

    private const int DenialSearchDepth = 4;

    private readonly Func<CancellationToken, Task<NodeReading>> _read;
    private readonly LastGoodOptions _options;
    private readonly TimeProvider _time;
    private readonly MemoryRules _rules = new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Lock _state = new();
    private readonly long _origin;
    private readonly Dictionary<string, (double Cpu, long At)> _cpu = [with(StringComparer.Ordinal)];
    private InfoReading? _last;
    private Exception? _lastError;
    private long _lastAt;

    public RedisInfoWatch(Func<CancellationToken, Task<IReadOnlyList<NodeInfo>>> read, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time)
        : this(Wrapped(read), options, time)
    {
    }

    private RedisInfoWatch(Func<CancellationToken, Task<NodeReading>> read, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time)
    {
        _read = read ?? throw new ArgumentNullException(nameof(read));
        _options = LastGoodOptions.Over(options);
        _time = time ?? throw new ArgumentNullException(nameof(time));
        _origin = _time.GetTimestamp();
    }

    /// <summary>A watch that reads <c>INFO</c> from the primary and the replica of every scan unit.</summary>
    public static RedisInfoWatch Over(IScanUnits units, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time) =>
        new(ct => ReadUnitsAsync(units, ct), options, time);

    /// <summary>The replica a refusal names and what the server said ("replica r of u: NOPERM ..."), with whether it is an ACL denial; null when the refusal is not a replica's refusal of INFO.</summary>
    public static ReplicaRefusal? ReplicaDenial(Exception? refusal)
    {
        for (var depth = 0; refusal is not null && depth < DenialSearchDepth; depth++, refusal = refusal.InnerException)
        {
            if (Named(refusal.Message, AclMarker) is { } acl)
            {
                return new ReplicaRefusal(acl, ReplicaRefusalKind.Acl);
            }

            if (Named(refusal.Message, UnavailableMarker) is { } unavailable)
            {
                return new ReplicaRefusal(unavailable, ReplicaRefusalKind.Disabled);
            }

            if (Named(refusal.Message, RefusedMarker) is { } other)
            {
                return new ReplicaRefusal(other, ReplicaRefusalKind.Other);
            }
        }

        return null;
    }

    /// <summary>The latest reading, or a new one when it is older than the interval; a failed read is kept for the interval too.</summary>
    public async ValueTask<InfoReading> ReadAsync(CancellationToken cancellationToken)
    {
        var options = _options.CurrentValue;
        if (Cached(options) is { } fresh)
        {
            return fresh;
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Cached(options) is { } again)
            {
                return again;
            }

            try
            {
                // When some nodes refused admin mode and scripts, the others were read, and what they show is judged before the refusal holds the rate.
                var (nodes, refusal) = await _read(cancellationToken).ConfigureAwait(false);

                var stamp = _time.GetTimestamp();
                var loads = Loads(nodes, stamp);
                var reading = new InfoReading(loads, _rules.Evaluate(nodes, _time.GetElapsedTime(_origin, stamp), options), refusal);
                lock (_state)
                {
                    (_last, _lastError, _lastAt) = (reading, null, stamp);
                }

                return reading;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not OperationCanceledException && ex is not OutOfMemoryException)
            {
                lock (_state)
                {
                    (_last, _lastError, _lastAt) = (null, ex, _time.GetTimestamp());
                }

                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }


    private static Func<CancellationToken, Task<NodeReading>> Wrapped(Func<CancellationToken, Task<IReadOnlyList<NodeInfo>>> read) =>
        read is null ? throw new ArgumentNullException(nameof(read)) : async ct => new NodeReading(await read(ct).ConfigureAwait(false));

    private static async Task<NodeReading> ReadUnitsAsync(IScanUnits units, CancellationToken cancellationToken)
    {
        // All nodes are read together, so the time limit of a reading covers the slowest node, not their sum.
        // At most a few INFO calls are in flight, so a large topology does not open a burst on the connection.
        using var limit = new SemaphoreSlim(MaxConcurrentReads);
        var reads = new List<Task<NodeInfo>>();
        foreach (var unit in await units.ListAsync(cancellationToken).ConfigureAwait(false))
        {
            reads.Add(InfoAsync(limit, unit.Id, false, string.Empty, unit.Primary, cancellationToken));
            foreach (var replica in unit.ReplicasToJudge)
            {
                // A replica the topology names but the connection cannot reach counts as down, not as absent.
                reads.Add(replica.Server is { IsConnected: true } server ? InfoAsync(limit, unit.Id, true, replica.Name, server, cancellationToken) : Task.FromResult(NodeInfo.Down(unit.Id, replica.Name)));
            }
        }

        try
        {
            return new NodeReading(await Task.WhenAll(reads).ConfigureAwait(false));
        }
        catch (Exception) when (reads.Exists(read => read.IsFaulted))
        {
            // WhenAll rethrows one failure of the nodes and drops the readings of the others. A refusal of admin mode and scripts on one node must not hide a failure of another that is
            // none, so the first failure that is no refusal is the one thrown. When every failure is a refusal, the nodes that answered are kept with it, so a node that is red
            // is judged before the refusal holds the rate; with no node answering, the refusal is thrown as it is.
            var failures = reads.Where(read => read.IsFaulted).SelectMany(read => read.Exception!.InnerExceptions).ToList();
            var other = failures.Find(failure => !RedisUtils.IsAdminModeRequired(failure));
            if (other is null && reads.Exists(read => read.IsCompletedSuccessfully))
            {
                cancellationToken.ThrowIfCancellationRequested();
                return new NodeReading([.. reads.Where(read => read.IsCompletedSuccessfully).Select(read => read.Result)], failures[0]);
            }

            ExceptionDispatchInfo.Capture(other ?? failures[0]).Throw();
            throw;
        }
    }

    private static string? Named(string message, string marker) =>
        message.IndexOf(marker, StringComparison.Ordinal) is var at and >= 0 ? message[(at + marker.Length)..] : null;

    private static async Task<NodeInfo> InfoAsync(SemaphoreSlim limit, string unit, bool isReplica, string node, IServer server, CancellationToken cancellationToken)
    {
        await limit.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // The client refuses INFO without admin mode, so it is read through a script then (ServerInfo). A refusal of both, a failure or an incomplete reply throws: the rate holds at its start on the first, and reads red on the others.
            var reply = await ServerInfo.ReadAsync(server, [], cancellationToken).ConfigureAwait(false);
            return NodeInfo.Parse(unit, isReplica, reply ?? string.Empty, node);
        }
        catch (Exception ex) when (isReplica && !RedisUtils.IsAdminModeRequired(ex) && RedisUtils.RefusesScript(ex))
        {
            // A replica that refuses INFO for good (an ACL, with admin mode on) is as unreadable as one the client refuses it for: it is not judged, and the primaries are. A primary that refuses stays a failure.
            // The replica and the server's own error stay in the message, so the alert can name them (ReplicaDenial). Any permission error is marked as an ACL denial, and only a confirmed unknown or disabled command as one the server does not run.
            throw new RedisCommandException($"{RedisUtils.AdminModeRefusal}: {RefusalMarker(ex)}replica {node} of {unit}: {ex.Message}", ex);
        }
        finally
        {
            limit.Release();
        }
    }

    private static string RefusalMarker(Exception ex)
    {
        if (RedisUtils.IsPermissionError(ex))
        {
            return AclMarker;
        }

        return RedisUtils.IsUnsupportedCommand(ex) ? UnavailableMarker : RefusedMarker;
    }

    // The reading or the failure of the last interval, or null when a new read is due.
    private InfoReading? Cached(KeyMoveMoverOptions options)
    {
        InfoReading? last;
        Exception? error;
        long at;
        lock (_state)
        {
            (last, error, at) = (_last, _lastError, _lastAt);
        }

        if ((last is null && error is null) || _time.GetElapsedTime(at) >= options.EvaluationInterval)
        {
            return null;
        }

        return last ?? throw new InvalidOperationException("INFO could not be read: " + error!.Message, error);
    }

    private List<NodeLoad> Loads(IReadOnlyList<NodeInfo> nodes, long now)
    {
        var loads = new List<NodeLoad>();
        foreach (var node in nodes)
        {
            var id = node.Unit + (node.IsReplica ? "/r:" + node.Node : "/p");
            double? percent = null;

            // A replica that could not be reached has no reading to compare.
            var reached = node.Policy.Length > 0;
            if (reached && _cpu.TryGetValue(id, out var before) && now > before.At && node.CpuSeconds >= before.Cpu)
            {
                percent = (node.CpuSeconds - before.Cpu) * 100 / _time.GetElapsedTime(before.At, now).TotalSeconds;
            }

            if (reached)
            {
                _cpu[id] = (node.CpuSeconds, now);
            }

            long? lag = null;
            if (node.IsReplica && node.ReplOffset is { } own && nodes.FirstOrDefault(n => !n.IsReplica && n.Unit == node.Unit)?.ReplOffset is { } primary)
            {
                lag = Math.Max(0, primary - own);
            }

            loads.Add(new NodeLoad(node.Unit, node.IsReplica, percent, lag, node.LinkUp == false));
        }

        return loads;
    }
}
