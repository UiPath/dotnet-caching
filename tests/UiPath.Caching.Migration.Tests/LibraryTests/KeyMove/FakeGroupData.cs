using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

internal sealed class FakeGroupData : IGroupDataOps
{
    public long Standard { get; set; }

    public bool Blocked { get; set; }

    // Of the keys in Standard, how many have no TTL, and the first names in sorted order.
    public long StandardNoTtl { get; set; }

    public IReadOnlyList<string>? StandardNames { get; set; }

    // A walk that stopped between pages on a hold or another identity.
    public bool Stopped { get; set; }

    // Runs once, during the next inventory, whatever it finds.
    public Func<Task>? DuringCount { get; set; }

    // Runs during every inventory: a count that takes time on the test clock.
    public Func<CancellationToken, Task>? EachCount { get; set; }

    public bool PurgeWorks { get; set; } = true;

    public List<string> Calls { get; } = [];

    // Runs once, after the first inventory that found a key: a state that moves, or a lease that is lost, between the inventory and the purge.
    public Func<Task>? AfterFirstCount { get; set; }

    // Runs once, at the end of the first standard purge: a lease taken over while N was being deleted.
    public Func<Task>? AfterStandardPurge { get; set; }

    public List<DataGuard> Guards { get; } = [];

    public async Task<StandardInspection> InspectStandardAsync(string group, CancellationToken cancellationToken)
    {
        Calls.Add("count");
        if (EachCount is { } each)
        {
            await each(cancellationToken);
        }

        if (DuringCount is { } during)
        {
            DuringCount = null;
            await during();
        }

        var found = Standard;
        if (found > 0 && AfterFirstCount is { } hook)
        {
            AfterFirstCount = null;
            await hook();
        }

        return new StandardInspection(found, Blocked, Stopped, StandardNoTtl, StandardNames);
    }

    public async Task<bool> PurgeStandardAsync(string group, DataGuard guard, CancellationToken cancellationToken)
    {
        Calls.Add("purge_n");
        Guards.Add(guard);
        if (PurgeWorks)
        {
            Standard = 0;
        }

        if (AfterStandardPurge is { } hook)
        {
            AfterStandardPurge = null;
            await hook();
        }

        return true;
    }

    public Task PurgeInPlaceAsync(string group, DataGuard guard, CancellationToken cancellationToken)
    {
        Calls.Add("purge_l");
        Guards.Add(guard);
        return Task.CompletedTask;
    }
}
