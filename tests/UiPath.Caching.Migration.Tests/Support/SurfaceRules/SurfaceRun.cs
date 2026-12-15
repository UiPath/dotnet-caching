namespace UiPath.Caching.Migration.Tests.Support.SurfaceRules;

/// <summary>Every member of a call table called once, each on its own key.</summary>
internal static class SurfaceRun
{
    private const string KeyPrefix = "k";

    private const string Threw = "threw:";

    /// <summary>The keys the calls of a table use, for a kit that prepares its keys.</summary>
    public static string[] Keys(int count) => [.. Enumerable.Range(0, count).Select(i => KeyPrefix + i)];

    /// <summary>The answers by member name, as <c>Name=answer</c> words in name order; an exception is an answer that no table expects.</summary>
    public static async Task<string> AnswersAsync<TCache>(IReadOnlyDictionary<string, Func<TCache, SurfaceProbe, CancellationToken, Task<string>>> calls, TCache cache, DateTimeOffset now, CancellationToken token)
    {
        var answers = new SortedDictionary<string, List<string>>(StringComparer.Ordinal);
        var index = 0;
        foreach (var (member, call) in calls.OrderBy(c => c.Key, StringComparer.Ordinal))
        {
            var probe = new SurfaceProbe(KeyPrefix + index++, now);
            string answer;
            try
            {
                answer = await call(cache, probe, token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !token.IsCancellationRequested)
            {
                answer = Threw + ex.GetType().Name;
            }

            var name = SurfaceResults.MemberName(member);
            if (!answers.TryGetValue(name, out var seen))
            {
                answers[name] = seen = [];
            }

            seen.Add(answer);
        }

        return string.Join(' ', answers.Select(a => $"{a.Key}={string.Join('|', a.Value.Distinct().Order(StringComparer.Ordinal))}"));
    }
}
