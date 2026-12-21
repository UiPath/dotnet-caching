namespace UiPath.Caching.Migration.KeyMove;

/// <summary>State comes from the Dst. Control evidence can survive on the Src while the Dst is unavailable.</summary>
internal sealed class TwoServerStateReader(StateStore dstStore, ControlSampler dstSampler, SrcRecordReader srcRecord, FinishedFormatMoveReader? finishedFormat = null) : IInstanceStateReader
{
    public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => dstStore.ReadStoredAsync(group, cancellationToken);

    public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) =>
        MergedAsync(group, dstSampler.ProbeAsync, cancellationToken);

    public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) =>
        MergedAsync(group, dstSampler.SampleAsync, cancellationToken);

    public Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken) =>
        srcRecord.ReadAsync(group, cancellationToken);

    public Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken) =>
        dstSampler.SampleAsync(group, cancellationToken);

    public Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken) =>
        finishedFormat?.CheckAsync(group, id, cancellationToken) ?? Task.FromResult(FormatMoveCheck.Other);

    public IReadOnlyList<string> EnrollmentRecordNames(string group) => finishedFormat?.EnrollmentRecordNames(group) ?? [];

    public Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken) =>
        finishedFormat?.EnrollmentOwnedAsync(group, state, cancellationToken) ?? Task.FromResult(false);

    private async Task<ControlSample?> MergedAsync(string group, Func<string, CancellationToken, Task<ControlSample?>> dst, CancellationToken cancellationToken)
    {
        var dstSample = await dst(group, cancellationToken).ConfigureAwait(false);
        try
        {
            var src = await ProbeSourceAsync(group, cancellationToken).ConfigureAwait(false);
            return SampleMerge.Highest(src, dstSample);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            throw new SourceSampleUnavailableException(dstSample, ex);
        }
    }

    internal sealed class SourceSampleUnavailableException(ControlSample? destination, Exception inner)
        : RedisException("The source control sample is unavailable.", inner)
    {
        public ControlSample? Destination { get; } = destination;
    }
}
