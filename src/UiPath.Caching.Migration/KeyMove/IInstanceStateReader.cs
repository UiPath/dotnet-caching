namespace UiPath.Caching.Migration.KeyMove;

internal interface IInstanceStateReader : IStateReader
{
    Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken);

    Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken);

    /// <summary>Whether <paramref name="id"/> is the group's format move that the source holds, and whether it has finished.</summary>
    Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken);

    /// <summary>The names of the records an instance enrollment of the group leaves on the two instances, for an operator who has to remove them; empty when the reader cannot name them.</summary>
    IReadOnlyList<string> EnrollmentRecordNames(string group);

    Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken);
}
