namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The key moves of the node's groups as the router's cutover reads them: a group whose move is not at off never takes the source.</summary>
internal sealed class MoveRoutes(IEnumerable<GroupRegistration> groups, Func<string, CancellationToken, Task<StateRecord?>> read, Action<KeyMoveAlert>? alert = null)
{
    internal const string SettingMissing = "cutover_setting_missing";

    private readonly Dictionary<string, bool> _instanceMoves = groups.ToDictionary(group => group.Name, group => group.InstanceMove, StringComparer.Ordinal);
    private readonly Dictionary<string, ActedState> _known = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();

    /// <summary>The last durable state the node's own key move read, which may be newer than the one this route read.</summary>
    internal Func<string, ActedState?>? ReadByNode { get; set; }

    /// <summary>True for a group of an instance move: the key move it needs before it is done, so no in-place key is left to go back to.</summary>
    public bool Always(string group) => _instanceMoves.TryGetValue(group, out var instanceMove) && instanceMove;

    /// <summary>True for a group whose recorded state decides, so it is read.</summary>
    public bool Follows(string group) => _instanceMoves.TryGetValue(group, out var instanceMove) && !instanceMove;

    /// <summary>Reads the state record once; it throws when the record cannot be read, holds no identity or is older than one already read, which says nothing about the stage.</summary>
    public async Task<MoveStage> ReadAsync(string group, CancellationToken cancellationToken)
    {
        var state = await read(group, cancellationToken).ConfigureAwait(false);
        if (state is null)
        {
            return LeftOff(group) ? MoveStage.Moving : MoveStage.Absent;
        }

        Follow(group, state);
        return StageOf(state);
    }

    /// <summary>Tells the application that only the key move keeps the group on the library path.</summary>
    public void TellSettingMissing(string group)
    {
        try
        {
            alert?.Invoke(new KeyMoveAlert(group, SettingMissing, "The cutover setting is off or missing; the key move keeps the group on the library path."));
        }
        catch (Exception)
        {
            // Ignored on purpose: the callback belongs to the application, and its failure must not stop the reads of the other groups.
        }
    }

    // A state written but not durable can still be undone, so the way back to off counts only once it is.
    private static MoveStage StageOf(StateRecord state) =>
        state.State == KeyMoveStates.Off && (state.Durable || CameFromOff(state)) ? MoveStage.Off : MoveStage.Moving;

    private static bool CameFromOff(StateRecord state) =>
        state.Prev.Length == 0 || state.Prev.StartsWith(KeyMoveStates.Off + ":", StringComparison.Ordinal);

    // The record is gone, but the key move read a stage that is not off, and this route did not read a later one.
    private bool LeftOff(string group)
    {
        if (ReadByNode?.Invoke(group) is not { } last || last.State == KeyMoveStates.Off)
        {
            return false;
        }

        lock (_gate)
        {
            return !_known.TryGetValue(group, out var known) || known.Ep <= last.Ep;
        }
    }

    // The key move refuses the same records, so its nodes and this route follow one state.
    private void Follow(string group, StateRecord state)
    {
        lock (_gate)
        {
            if (_known.GetValueOrDefault(group)?.Refuses(state) == true || ReadByNode?.Invoke(group)?.Refuses(state) == true)
            {
                throw new InvalidOperationException("The state record is older than the one this node already read.");
            }

            if (state.Durable)
            {
                _known[group] = ActedState.From(state);
            }
        }
    }
}
