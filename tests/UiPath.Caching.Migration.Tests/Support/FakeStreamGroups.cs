using StackExchange.Redis;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>The consumer groups of some streams in memory: a null idle time is a group no consumer ever read from.</summary>
internal sealed class FakeStreamGroups : IStreamGroupSource
{
    private readonly Dictionary<(string Stream, string Group), TimeSpan?> _idle = [];
    private readonly Dictionary<string, List<string>> _names = [];

    public int GroupReads { get; private set; }

    /// <summary>How many idle times were asked for.</summary>
    public int Lookups { get; private set; }

    public Exception? Failure { get; set; }

    /// <summary>Runs before a group's idle time is answered, as the time its lookup takes.</summary>
    public Action<string>? Lookup { get; set; }

    public void Add(string stream, string group, TimeSpan? idle)
    {
        _idle[(stream, group)] = idle;
        if (!_names.TryGetValue(stream, out var names))
        {
            _names[stream] = names = [];
        }

        names.Add(group);
    }

    public Task<IReadOnlyList<string>> GroupsAsync(RedisKey stream, CancellationToken cancellationToken)
    {
        GroupReads++;
        if (Failure is { } failure)
        {
            return Task.FromException<IReadOnlyList<string>>(failure);
        }

        IReadOnlyList<string> groups = _names.TryGetValue(stream.ToString(), out var names) ? [.. names] : [];
        return Task.FromResult(groups);
    }

    public Task<TimeSpan?> IdleAsync(RedisKey stream, string group, CancellationToken cancellationToken)
    {
        Lookups++;
        Lookup?.Invoke(group);
        return Task.FromResult(_idle[(stream.ToString(), group)]);
    }
}
