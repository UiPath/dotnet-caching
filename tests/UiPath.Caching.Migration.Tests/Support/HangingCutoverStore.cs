namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A store that ignores its token and answers nothing. Release it before a node that uses it is disposed, since the dispose waits for a pass that is inside a read.</summary>
internal sealed class HangingCutoverStore : ICutoverStore
{
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Release() => _released.TrySetResult();

    public Task<SwitchRead> ReadStateAsync(string group, CancellationToken cancellationToken) => HangAsync<SwitchRead>();

    public Task RestoreSwitchAsync(string group, CancellationToken cancellationToken) => HangAsync<bool>();

    public Task<IReadOnlyList<NodeEntry>> ReadNodesAsync(CancellationToken cancellationToken) => HangAsync<IReadOnlyList<NodeEntry>>();

    public Task<AckPublish> PublishAckAsync(string group, string field, string incarnation, long generation, CancellationToken cancellationToken) => HangAsync<AckPublish>();

    public Task<IReadOnlyDictionary<string, string>> ReadAcksAsync(string group, CancellationToken cancellationToken) => HangAsync<IReadOnlyDictionary<string, string>>();

    public Task<bool> CommitSwitchAsync(string group, IReadOnlyList<KeyValuePair<string, string>> acknowledgements, CancellationToken cancellationToken) => HangAsync<bool>();

    private async Task<T> HangAsync<T>()
    {
        await _released.Task;
        throw new OperationCanceledException("The store was released.");
    }
}
