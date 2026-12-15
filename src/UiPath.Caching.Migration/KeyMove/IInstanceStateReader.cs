namespace UiPath.Caching.Migration.KeyMove;

internal interface IInstanceStateReader : IStateReader
{
    Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken);

    Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken);

    /// <summary>Whether <paramref name="id"/> is the group's format move that the source holds, and whether it has finished.</summary>
    Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken);
}
