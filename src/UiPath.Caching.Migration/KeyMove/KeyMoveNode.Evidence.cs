namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class KeyMoveNode
{
    // Every start of the process takes receipts under its own name.
    private readonly string _receiptName = MoveScripts.NewNonce();
    private MarkTicker? _ticker;
    private InfoRoute[] _infoRoutes = [];

    /// <summary>The failover evidence this node uses, one mode for all its groups and both sides of a move.</summary>
    internal EvidenceMode Evidence { get; }

    // The parts of an instance move that were built for one mode keep it.
    private bool KeepsItsEvidence => InstanceParts is { Generations: not EvidenceGenerations };

    /// <summary>The marks of both sides over the connections of an instance move, for its host.</summary>
    internal MoveMarks MarksOn(SideConnections connections) => new(connections.Barrier, MoveKeyNames.MarkOf(Setup.LibraryPrefix), _receiptName, _time);

    /// <summary>Asks both servers of an instance move for the strong evidence, before the host builds anything over them.</summary>
    internal async Task SettleEvidenceAsync(SideConnections connections, CancellationToken cancellationToken)
    {
        await AskEvidenceAsync(connections, null, cancellationToken).ConfigureAwait(false);
        Evidence.Use(Evidence.WantsSimple());
    }

    /// <summary>Looks at the failover evidence now, as the check of the connection does, for tests.</summary>
    internal Task FollowEvidenceNowAsync() => RewireAloneAsync(FollowEvidenceAsync, [.. Setup.Groups.Select(g => g.Name)], _stop!.Token);

    // Without a connection of its own the node has no server to ask: its claim is the host's, and it proves with the replication id. Parts that keep their mode leave nothing to ask either.
    private async Task AskEvidenceAsync(SideConnections? instance, IDatabase? local, CancellationToken cancellationToken)
    {
        if (!Evidence.ShouldAsk())
        {
            return;
        }

        var key = MoveKeyNames.MarkOf(Setup.LibraryPrefix);
        (string, Func<CancellationToken, Task<EvidenceAnswer>>) Side(string name, IDatabase database) => (name, ct => EvidenceProbe.AskAsync(database, key, _time, ct));
        IReadOnlyList<(string, Func<CancellationToken, Task<EvidenceAnswer>>)> sides = (instance, local) switch
        {
            _ when KeepsItsEvidence => [],
            ({ } connections, _) => [.. new[] { RecordSide.Src, RecordSide.Dst }.Select(side => Side(SideCapabilities.Label(side), connections.Barrier(side)))],
            (null, { } database) => [Side("server", database)],
            _ => [],
        };
        await Evidence.AskAsync(sides, cancellationToken).ConfigureAwait(false);
    }

    private IDatabase? LocalEvidence(IConnectionMultiplexer? connection) =>
        connection is null ? null : SideConnections.Prefixed(connection.GetDatabase(_connector!.Database.Database), _connectorPrefix);

    // The mode of the node follows the states it reads and what its servers answer. A change replaces every service that proves, as a new connection does.
    private async Task FollowEvidenceAsync(string[] names, CancellationToken cancellationToken)
    {
        if (KeepsItsEvidence || _wiring is not { } wiring)
        {
            return;
        }

        await AskEvidenceAsync(InstanceParts?.Connections, LocalEvidence(wiring.ClaimConnection), cancellationToken).ConfigureAwait(false);
        var simple = Evidence.WantsSimple();
        if (simple == wiring.Evidence.Simple)
        {
            ReadInfoOnOwnConnections(wiring);
            return;
        }

        // The leader stops first, so no step of it begins in one mode and ends in the other.
        if (_driver is not null)
        {
            await _driver.StopAsync().ConfigureAwait(false);
        }

        Evidence.Use(simple);
        try
        {
            await RewireAsync(names, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ReferenceEquals(_wiring, wiring))
        {
            // The services of the previous mode are still the ones in use, so its leader goes on with them until the next check.
            Evidence.Use(wiring.Evidence.Simple);
            if (_driver is not null)
            {
                StartDriver(wiring, names, cancellationToken);
                Runtime = RuntimeOf(wiring);
            }

            throw;
        }
    }

    private WiredEvidence EvidenceOf(MoveMarks? marks, MoveKeyNames names) => new(Evidence, marks is not null, !names.NeedsContractSlotIndex);

    private bool AllowsEvidence(string group) => Monitor.CurrentState(group) is not { } state || AllowsEvidence(state);

    private bool AllowsEvidence(StateRecord state) => _wiring is { } wiring && wiring.Evidence.Judge(state) == EvidenceVerdict.Go;

    // The state as the movers of this node may act on it.
    private async Task<StateRecord?> ReadMovableStateAsync(string group, CancellationToken cancellationToken) =>
        await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } state && AllowsEvidence(state) ? state : null;

    // The new ticker starts before the old one stops, so the mark of a running move is never left alone.
    private async Task ReplaceTickerAsync(Wiring? wiring)
    {
        ReadInfoOnOwnConnections(wiring);
        var previous = _ticker;
        _ticker = null;
        if (wiring?.Marks is { } marks)
        {
            // Both forms of a key move are on one server, which has one mark.
            _ticker = new MarkTicker(marks.Generations, wiring.Instance ? [RecordSide.Src, RecordSide.Dst] : [RecordSide.Dst], Evidence.MovesInSimple, _time);
            _ticker.Start();
        }

        if (previous is not null)
        {
            await previous.DisposeAsync().ConfigureAwait(false);
        }
    }

    // A server of a simple move may refuse INFO in a script, which is how a connection of the application reads it without admin mode. The views follow a reconnect, so this looks again.
    private void ReadInfoOnOwnConnections(Wiring? wiring)
    {
        InfoRoute[] routes = (wiring, InstanceParts) switch
        {
            ({ Marks: { } marks }, { } parts) => [.. new[] { RecordSide.Src, RecordSide.Dst }.Select(side => new InfoRoute(parts.Views.Prefixed(side).Multiplexer, parts.Connections.Barrier(side).Multiplexer, marks.Generations, side))],
            ({ Marks: { } marks, ClaimConnection: { } own }, null) => [new InfoRoute(wiring.Database.Multiplexer, own, marks.Generations, RecordSide.Dst)],
            _ => [],
        };
        if (routes.AsSpan().SequenceEqual(_infoRoutes))
        {
            return;
        }

        foreach (var route in routes)
        {
            ServerInfo.ReadOver(route);
        }

        foreach (var route in _infoRoutes.Except(routes))
        {
            ServerInfo.EndReadOver(route);
        }

        _infoRoutes = routes;
    }
}
