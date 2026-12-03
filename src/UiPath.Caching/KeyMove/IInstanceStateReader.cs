namespace UiPath.Caching.KeyMove;

internal interface IInstanceStateReader : IStateReader
{
    Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken);

    Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken);
}
