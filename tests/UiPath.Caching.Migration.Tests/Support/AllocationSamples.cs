namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>
/// The least of a few samples of what one piece of code allocates. A background collection that starts during a sample drops the unused rest of the thread's allocation space,
/// and the runtime still counts it, up to 8 KB, as allocated by the thread. That only ever adds, so the least sample is the cost of the code.
/// </summary>
internal static class AllocationSamples
{
    private const int Count = 5;

    public static long Least(Func<long> sample) => Enumerable.Range(0, Count).Min(_ => sample());

    public static async Task<long> LeastAsync(Func<Task<long>> sample)
    {
        var least = long.MaxValue;
        for (var taken = 0; taken < Count; taken++)
        {
            least = Math.Min(least, await sample());
        }

        return least;
    }
}
