using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The end of an in-place move as its durable state and committed control records show it, for the router claim's operator commands.</summary>
internal sealed class RouterClaimEvidence(IRecordReader records, Func<string, CancellationToken, Task<StateRecord?>> readState) : IClaimEvidence
{
    private const string Committed = "1";

    public async Task<ClaimTerminal?> ReadTerminalAsync(string group, CancellationToken cancellationToken)
    {
        var state = await readState(group, cancellationToken).ConfigureAwait(false);
        var swept = state is { Durable: true, State: KeyMoveStates.Done, Id.Length: > 0 } && state.Swept == state.Id;
        if (state is null || !(swept || state is { Durable: true, State: KeyMoveStates.Off }))
        {
            return null;
        }

        var controls = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
        if (!controls.Any(record => Commits(record.Fields, state)))
        {
            return null;
        }

        return new ClaimTerminal(state.Ep, swept, swept ? null : state.Release);
    }

    public async Task<bool> ShowsTerminalAsync(string group, CancellationToken cancellationToken)
    {
        if (await readState(group, cancellationToken).ConfigureAwait(false) is { State: KeyMoveStates.Off or KeyMoveStates.Done })
        {
            return true;
        }

        var controls = await records.ReadAllAsync(group, cancellationToken).ConfigureAwait(false);
        return controls.Any(record => record.Fields.GetValueOrDefault(StateFields.State) is KeyMoveStates.Off or KeyMoveStates.Done);
    }

    // The operator commands do not remove groups, so nothing is removable through this evidence.
    public Task<bool> RemovableAsync(string group, CancellationToken cancellationToken) => Task.FromResult(false);

    private static bool Commits(IReadOnlyDictionary<string, string> fields, StateRecord state) =>
        fields.GetValueOrDefault(StateFields.Durable) == Committed &&
        fields.GetValueOrDefault(StateFields.Ep) == state.Ep.ToString(CultureInfo.InvariantCulture) &&
        fields.GetValueOrDefault(StateFields.Id) == state.Id &&
        fields.GetValueOrDefault(StateFields.State) == state.State;
}
