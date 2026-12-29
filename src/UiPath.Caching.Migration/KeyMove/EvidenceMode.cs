namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The failover evidence of this node, one mode for both sides. The mode a running move was started in comes first, then the setting, then what the servers give.</summary>
internal sealed class EvidenceMode(FailoverEvidence setting, IReadOnlyList<string> groups, Func<string, StateRecord?> stateOf, Action<KeyMoveAlert>? alert, TimeProvider time)
{
    /// <summary>The alert of a side that does not give the strong evidence.</summary>
    public const string FallbackAlert = "instance_evidence_fallback";

    /// <summary>The automatic hold of a move that was started with the strong evidence, on a node that cannot use it.</summary>
    public const string LostHold = "instance_evidence_lost";

    internal static readonly TimeSpan AskAgainAfter = TimeSpan.FromSeconds(2);

    internal static readonly TimeSpan DoubtAfter = TimeSpan.FromSeconds(10);

    private readonly Lock _lock = new();
    private readonly Dictionary<string, FailoverEvidence> _running = [];
    private readonly HashSet<string> _told = [];
    private Dictionary<string, bool?>? _strong;
    private long? _askedAt;
    private bool _doubted;

    /// <summary>Whether the services of the node are built, or about to be, for the simple mode.</summary>
    public bool Simple { get; private set; } = setting == FailoverEvidence.Simple;

    /// <summary>Whether every side gives the strong evidence; null while one has not answered.</summary>
    public bool? StrongGiven
    {
        get
        {
            lock (_lock)
            {
                return Given();
            }
        }
    }

    /// <summary>The mode that a stored state binds every node to; null when it holds no move.</summary>
    public static FailoverEvidence? Of(StateRecord state)
    {
        if (state.Field(StateFields.FailoverEvidence) == StateFields.SimpleEvidence)
        {
            return FailoverEvidence.Simple;
        }

        return state.MoveFinished || HoldsNoMove(state) ? null : FailoverEvidence.Strong;
    }

    /// <summary>The mode the services have to be built for.</summary>
    public bool WantsSimple()
    {
        lock (_lock)
        {
            Observe();
            if (_running.Count > 0)
            {
                return Runs(FailoverEvidence.Simple);
            }

            return setting == FailoverEvidence.Simple || Given() == false;
        }
    }

    public void Use(bool simple) => Simple = simple;

    /// <summary>Whether a group moves in the simple mode, so its marks have to be kept fresh.</summary>
    public bool MovesInSimple()
    {
        lock (_lock)
        {
            Observe();
            return Runs(FailoverEvidence.Simple);
        }
    }

    /// <summary>Whether services built for one mode may work on a group in this state.</summary>
    public EvidenceVerdict Judge(StateRecord state, bool simple)
    {
        switch (Of(state))
        {
            case FailoverEvidence.Simple:
                return simple ? EvidenceVerdict.Go : EvidenceVerdict.Wait;
            case FailoverEvidence.Strong when simple:
                // Another group runs in the simple mode, and a node has one mode for all its groups.
                return WantsSimple() ? EvidenceVerdict.Lost : EvidenceVerdict.Wait;
            case FailoverEvidence.Strong:
                return StrongGiven == false ? EvidenceVerdict.Lost : EvidenceVerdict.Go;
            default:
                return EvidenceVerdict.Go;
        }
    }

    /// <summary>A proof failed, which can mean that a server no longer gives the strong evidence.</summary>
    public void Doubt()
    {
        lock (_lock)
        {
            _doubted = true;
        }
    }

    /// <summary>Whether the sides have to be asked now.</summary>
    public bool ShouldAsk()
    {
        lock (_lock)
        {
            Observe();
            var strongRuns = Runs(FailoverEvidence.Strong) && !Runs(FailoverEvidence.Simple);
            if (setting == FailoverEvidence.Simple && !strongRuns)
            {
                return false;
            }

            var given = Given();
            if (_askedAt is not { } at)
            {
                return true;
            }

            var since = time.GetElapsedTime(at);
            return (given is null || (given == false && strongRuns)) ? since >= AskAgainAfter : _doubted && given == true && since >= DoubtAfter;
        }
    }

    /// <summary>Asks every side; one that does not answer keeps what it said before. Without a side the strong evidence is taken as given.</summary>
    public async Task AskAsync(IReadOnlyList<(string Side, Func<CancellationToken, Task<EvidenceAnswer>> Ask)> sides, CancellationToken cancellationToken)
    {
        var answers = await Task.WhenAll(sides.Select(side => side.Ask(cancellationToken))).ConfigureAwait(false);
        var lacking = new List<KeyMoveAlert>();
        lock (_lock)
        {
            _askedAt = time.GetTimestamp();
            _doubted = false;
            _strong ??= sides.ToDictionary(side => side.Side, _ => (bool?)null, StringComparer.Ordinal);
            foreach (var (side, answer) in sides.Zip(answers, static (side, answer) => (side.Side, answer)).Where(static pair => pair.answer.Answered))
            {
                _strong[side] = answer.Lacks is null;
                if (answer.Lacks is null)
                {
                    _told.Remove(side);
                }
                else if (setting == FailoverEvidence.Strong && _told.Add(side))
                {
                    lacking.Add(new KeyMoveAlert(string.Empty, FallbackAlert, $"{side}: {answer.Lacks}"));
                }
            }
        }

        foreach (var told in lacking)
        {
            alert?.Invoke(told);
        }
    }

    // An enrollment writes an off state that is not durable yet and whose predecessor is off too. A sweep of the destination after a way back still proves its deletes.
    private static bool HoldsNoMove(StateRecord state) =>
        state.State == KeyMoveStates.Off && state.Field(StateFields.ColdStart).Length == 0 && state.Field(StateFields.DestinationSweepPending) != state.Id &&
        (state.Durable || state.Prev.StartsWith(KeyMoveStates.Off + ":", StringComparison.Ordinal));

    // A state that is missing or was not read says nothing, so its group keeps the mode it had.
    private void Observe()
    {
        foreach (var group in groups)
        {
            if (stateOf(group) is not { } state)
            {
                continue;
            }

            if (Of(state) is { } mode)
            {
                _running[group] = mode;
            }
            else
            {
                _running.Remove(group);
            }
        }
    }

    private bool Runs(FailoverEvidence mode) => _running.ContainsValue(mode);

    private bool? Given()
    {
        if (_strong is null)
        {
            return null;
        }

        if (_strong.ContainsValue(false))
        {
            return false;
        }

        return _strong.ContainsValue(null) ? null : true;
    }
}
