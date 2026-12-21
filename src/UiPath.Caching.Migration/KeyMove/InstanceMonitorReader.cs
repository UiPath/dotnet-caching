namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The monitor's reader of an instance move: the state with the store's contract overlay, and samples from both instances.</summary>
internal sealed class InstanceMonitorReader(StateStore store, TwoServerStateReader samples) : IInstanceStateReader
{
    public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => store.ReadAsync(group, cancellationToken);

    public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => samples.ProbeAsync(group, cancellationToken);

    public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => samples.SampleAsync(group, cancellationToken);

    public Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken) => samples.ProbeSourceAsync(group, cancellationToken);

    public Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken) => samples.SampleDestinationAsync(group, cancellationToken);

    public Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken) => samples.CheckFormatMoveAsync(group, id, cancellationToken);

    public IReadOnlyList<string> EnrollmentRecordNames(string group) => samples.EnrollmentRecordNames(group);

    public Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken) => samples.EnrollmentOwnedAsync(group, state, cancellationToken);
}
