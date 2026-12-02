using UiPath.Caching.FeatureFlags;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Per-group settings a test writes as a plain function: read once when built, and again only when the test says so.</summary>
internal static class TestSettings
{
    private static readonly string[] KnownGroups = ["g", "g1", "g2", "A", "B", "h", "group", "other", "orders", "ofg", "journal", "grp", "cfg", "advg", "a+b", "g+1", string.Empty];

    /// <summary>How many groups one read of a setting covers.</summary>
    public static int GroupCount => KnownGroups.Length;

    public static RouterBuilder UseLibraryWhen(this RouterBuilder builder, Func<string, bool> predicate, TimeSpan? pollInterval = null) =>
        builder.UseLibraryWhen((group, _) => ValueTask.FromResult(predicate(group)), pollInterval);

    public static RouterBuilder UseCutoverWhen(this RouterBuilder builder, Func<string, bool> cutOver, TimeSpan? pollInterval = null) =>
        builder.UseCutoverWhen((group, _) => ValueTask.FromResult(cutOver(group)), pollInterval);

    public static RouterBuilder UseWriteFormatWhen(this RouterBuilder builder, Func<string, string?> format, TimeSpan? pollInterval = null) =>
        builder.UseWriteFormatWhen((group, _) => ValueTask.FromResult(format(group)), pollInterval);

    /// <summary>Reads <paramref name="read"/> once for the well-known test groups and <paramref name="groups"/>; the poller is not started until the router starts it.</summary>
    public static PolledGroups<T> Of<T>(Func<string, T> read, TimeProvider? clock = null, TimeSpan? interval = null, params string[] groups)
    {
        var polled = new PolledGroups<T>([.. KnownGroups, .. groups], (group, _) => ValueTask.FromResult(read(group)), interval ?? TimeSpan.FromSeconds(30), clock ?? new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        Refresh(polled);
        return polled;
    }

    /// <summary>Reads every group again, as a poll would.</summary>
    public static void Refresh<T>(PolledGroups<T> polled) => polled.RefreshAsync(CancellationToken.None).AsTask().GetAwaiter().GetResult();
}
