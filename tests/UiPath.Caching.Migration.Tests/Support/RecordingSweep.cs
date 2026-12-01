namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Records each sweep a Clear asks for, with the predicate it would delete by.</summary>
internal sealed class RecordingSweep : IVersionSweep
{
    public List<(string Pattern, Func<string, bool> Owned)> Calls { get; } = [];

    public Task<long> SweepAsync(string pattern, Func<string, bool> owned, CancellationToken cancellationToken)
    {
        Calls.Add((pattern, owned));
        return Task.FromResult(0L);
    }
}
