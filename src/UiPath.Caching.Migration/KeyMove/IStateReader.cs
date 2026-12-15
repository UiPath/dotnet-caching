namespace UiPath.Caching.Migration.KeyMove;

internal interface IStateReader
{
    Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken);

    Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken);

    Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken);
}
