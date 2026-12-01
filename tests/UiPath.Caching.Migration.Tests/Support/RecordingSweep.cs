namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Records each sweep a Clear asks for, with the predicate it would delete by.</summary>
internal sealed class RecordingSweep : IVersionSweep
{
    public List<(string Pattern, Func<string, bool> Owned)> Calls { get; } = [];

    /// <summary>Awaited by every sweep before it returns, when set.</summary>
    public Func<Task>? Hold { get; set; }

    public async Task<long> SweepAsync(string pattern, Func<string, bool> owned, CancellationToken cancellationToken)
    {
        Calls.Add((pattern, owned));
        if (Hold is { } hold)
        {
            await hold();
        }

        return 0L;
    }
}
