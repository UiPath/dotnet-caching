namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The reader a node's snapshot loop is built with before the connection exists; until it is attached every read fails, which the loop treats as no answer.</summary>
internal sealed class DeferredStateReader : IInstanceStateReader
{
    private volatile IStateReader? _inner;

    private IStateReader Inner => _inner ?? throw new RedisException("The state connection is not up yet.");

    private IInstanceStateReader Instance => Inner as IInstanceStateReader ?? throw new NotSupportedException("The state reader has no source instance.");

    public void Attach(IStateReader reader) => _inner = reader;

    public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => Inner.ReadAsync(group, cancellationToken);

    public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => Inner.ProbeAsync(group, cancellationToken);

    public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => Inner.SampleAsync(group, cancellationToken);

    public Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken) => Instance.ProbeSourceAsync(group, cancellationToken);

    public Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken) => Instance.SampleDestinationAsync(group, cancellationToken);

    public Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken) => Instance.CheckFormatMoveAsync(group, id, cancellationToken);

    public IReadOnlyList<string> EnrollmentRecordNames(string group) => Instance.EnrollmentRecordNames(group);

    public Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken) => Instance.EnrollmentOwnedAsync(group, state, cancellationToken);
}
