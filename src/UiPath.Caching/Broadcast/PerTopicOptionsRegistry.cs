using UiPath.Caching.Config;

namespace UiPath.Caching.Broadcast;

/// <summary>Internal implementation detail of per-topic options resolution for the Redis broadcast providers; public only for their DI constructors. Use <c>ICachingBuilder.ConfigureRedisStreamsTopic</c> and <c>ICachingBuilder.ConfigureRedisPubSubTopic</c> instead.</summary>
public sealed partial class PerTopicOptionsRegistry<TOptions> where TOptions : class
{
    private readonly Dictionary<string, List<Action<TOptions>>> _configures
        = [with(StringComparer.OrdinalIgnoreCase)];

    public PerTopicOptionsRegistry(IConfigurationSection topicsSection)
    {
        ArgumentNullException.ThrowIfNull(topicsSection);
        TopicsSection = topicsSection;
    }

    public IConfigurationSection TopicsSection { get; }

    public void Configure(string topicName, Action<TOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(topicName);
        ArgumentNullException.ThrowIfNull(configure);
        if (string.IsNullOrWhiteSpace(topicName))
        {
            throw new ArgumentException("Topic name must be a non-empty, non-whitespace string.", nameof(topicName));
        }

        var key = topicName.Trim();
        if (!_configures.TryGetValue(key, out var actions))
        {
            actions = [];
            _configures[key] = actions;
        }
        actions.Add(configure);
    }

    public IReadOnlyList<Action<TOptions>> GetActions(string topicName)
    {
        if (string.IsNullOrWhiteSpace(topicName))
        {
            return [];
        }

        return _configures.TryGetValue(topicName.Trim(), out var actions) ? actions : [];
    }

    /// <summary>Resolves per-topic options for <paramref name="topicKey"/>; null when no <c>Topics</c> entry matches and no code action is registered, so callers can use the app-wide options without a clone.</summary>
    /// <param name="clone">Factory producing a fresh clone of the app-wide options. Invoked only when overrides apply.</param>
    /// <param name="logger">Optional logger used to emit a Debug message when a <c>Topics</c> entry is skipped because its <c>Name</c> is blank. Pass <c>null</c> to skip the log.</param>
    public TOptions? Resolve(TopicKey topicKey, Func<TOptions> clone, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(clone);
        if (topicKey.IsNull)
        {
            return null;
        }

        IConfigurationSection? lastMatch = null;
        foreach (var child in TopicsSection.GetChildren())
        {
            var name = child["Name"];
            if (string.IsNullOrWhiteSpace(name))
            {
                if (logger?.IsEnabled(LogLevel.Debug) == true)
                {
                    LogMissingName(logger, child.Path);
                }
                continue;
            }

            if (string.Equals(name.Trim(), topicKey.Name, StringComparison.OrdinalIgnoreCase))
            {
                lastMatch = child;
            }
        }

        var actions = GetActions(topicKey.Name);
        if (lastMatch is null && actions.Count == 0)
        {
            return null;
        }

        var resolved = clone();
        if (lastMatch is not null)
        {
            ConfigurationBinding.Bind(lastMatch, resolved);
        }
        foreach (var action in actions)
        {
            action(resolved);
        }
        return resolved;
    }

    /// <summary>Whether any topic, resolved as it is for a stream (its configured entry, then its code), is left in a state <paramref name="changed"/> reports.</summary>
    internal bool AnyOverride(Func<TOptions> clone, Func<TOptions, bool> changed)
    {
        // As each topic resolves, with its configured entry bound before the code runs, since an action may read what the entry set.
        foreach (var name in TopicNames())
        {
            if (Resolve(new TopicKey(name), clone) is { } resolved && changed(resolved))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Every topic name that has a <c>Topics</c> entry or a code action.</summary>
    internal IReadOnlyCollection<string> TopicNames()
    {
        var names = new HashSet<string>(_configures.Keys, StringComparer.OrdinalIgnoreCase);
        names.UnionWith(TopicsSection.GetChildren().Select(child => child["Name"]?.Trim()).OfType<string>().Where(name => name.Length > 0));
        return names;
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Per-topic entry at '{Path}' has a missing or blank 'Name'; skipping.")]
    private static partial void LogMissingName(ILogger logger, string path);
}
