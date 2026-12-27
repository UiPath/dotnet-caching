using System.ComponentModel;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.Configuration;
using UiPath.Caching.Azure;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;

namespace UiPath.Caching.Tests.Config;

/// <summary>Checks that <c>appsettings.all.json</c> lists every binding-visible option.</summary>
public class AppSettingsAllJsonBindingTests
{
    private const string OrderPolicy = "Caching:Policies:MyApp.Models.Order";

    private static readonly string AppSettingsAllPath = Path.Combine(AppContext.BaseDirectory, "appsettings.all.json");

    private static readonly HashSet<Type> BindableGenerics =
    [
        typeof(IDictionary<,>), typeof(Dictionary<,>), typeof(IReadOnlyDictionary<,>),
        typeof(IList<>), typeof(List<>), typeof(IReadOnlyList<>), typeof(ICollection<>), typeof(IEnumerable<>),
    ];

    // SecondaryRedis is deliberately abbreviated, so it is not listed.
    // Listed as a comment: setting PollInterval, even to its default, turns the 5 s live default off.
    private static readonly (string Section, string Key)[] CommentedOutKeys = [("Caching:Broadcast:RedisStreams", "PollInterval")];

    public static TheoryData<string, Type[], string[]> DriftCases() => new()
    {
        { "Caching", [typeof(CacheOptions)], ["Connections", "AzureEntra", "Broadcast", "InMemoryRedis", "Redis", "InMemory", "ResiliencePolicies", "Queue"] },
        { "Caching:Connections:Redis", [typeof(RedisConnectionOptions)], [] },
        { "Caching:AzureEntra", [typeof(AzureEntraOptions)], [] },
        { "Caching:Broadcast:RedisStreams", [typeof(RedisStreamsTopicOptions)], ["Topics"] },
        { "Caching:Broadcast:RedisPubSub", [typeof(RedisPubSubTopicOptions)], ["Topics"] },
        { "Caching:InMemoryRedis", [typeof(InMemoryRedisCacheOptions)], [] },
        { "Caching:Redis", [typeof(RedisCacheOptions)], [] },
        { "Caching:Redis:FormatNegotiation", [typeof(FormatNegotiationOptions)], [] },
        { "Caching:InMemory", [typeof(InMemoryCacheOptions)], [] },
        { "Caching:ResiliencePolicies", [typeof(ResiliencePoliciesOptions)], [] },
        { "Caching:ResiliencePolicies", [typeof(ResilienceOptions)], [] },
        { "Caching:Queue:Redis", [typeof(RedisSetCacheOptions)], [] },
        { "Caching:Queue:InMemory", [typeof(InMemoryQueueCacheOptions)], [] },
        { "Caching:Queue:InMemoryRedis", [typeof(InMemoryRedisQueueCacheOptions)], [] },
        { OrderPolicy, [typeof(CachePolicy)], [] },
        { OrderPolicy + ":Rehydrate", [typeof(RehydrateOptions)], [] },
        { OrderPolicy + ":Lock", [typeof(LockProfile)], [] },
        { OrderPolicy + ":Serializer", [typeof(SerializerPolicy)], [] },
    };

    // A container only groups sections, so it must hold exactly the ones the file is expected to carry.
    public static TheoryData<string, string[]> ContainerCases() => new()
    {
        { "Caching:Connections", ["Redis", "SecondaryRedis"] },
        { "Caching:Broadcast", ["RedisStreams", "RedisPubSub"] },
        { "Caching:Queue", ["Redis", "InMemory", "InMemoryRedis"] },
        { "Caching:Policies", ["MyApp.Models.Order"] },
    };

    // A topic entry overrides only what it names, so its keys are checked one way: none may be unknown.
    public static TheoryData<string, Type> TopicCases() => new()
    {
        { "Caching:Broadcast:RedisStreams:Topics", typeof(RedisStreamsTopicOptions) },
        { "Caching:Broadcast:RedisPubSub:Topics", typeof(RedisPubSubTopicOptions) },
    };

    [Fact]
    public void The_file_is_valid_jsonc_and_binds_the_core_options()
    {
        var opts = BuildConfig().GetSection("Caching").Get<CacheOptions>();

        opts.Should().NotBeNull();
        opts!.KeyNamespace.Should().Be("app");
    }

    [Fact]
    public void Binds_from_configuration()
    {
        var policy = BuildConfig().GetSection(OrderPolicy).Get<CachePolicy>()!;

        policy.Serializer.Should().NotBeNull();
        policy.Serializer!.Write.Should().Be("messagepack");
        policy.Serializer.Read.Should().Equal("json", "messagepack");
        policy.Serializer.MigrateOnRead.Should().BeTrue();

        var options = BuildConfig().GetSection("Caching").Get<CacheOptions>()!;
        options.DisabledProviderFallback.Should().Be(KnownCacheProviderNames.InMemory);
    }

    [Fact]
    public void Redis_timeouts_bind_from_configuration()
    {
        var section = BuildConfig().GetSection("Caching:Connections:Redis");
        var options = section.Get<RedisConnectionOptions>()!;
        var configured = new RedisConfigurationOptionsProvider(Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance, Options.Create(options)).GetConfiguration();

        configured.ConnectTimeout.Should().Be(2500);
        configured.SyncTimeout.Should().Be(3000);
        configured.AsyncTimeout.Should().Be(3500);
    }

    [Fact]
    public void Copying_the_redis_streams_section_keeps_the_5_s_live_default()
    {
        var options = new RedisStreamsTopicOptions();

        UiPath.Caching.Config.ConfigurationBinding.Bind(BuildConfig().GetSection("Caching:Broadcast:RedisStreams"), options);

        options.PollInterval.Should().Be(TimeSpan.FromMilliseconds(250));
        options.EffectiveNotifiedPollInterval.Should().Be(TimeSpan.FromSeconds(1), "a listed PollInterval would count as set");
    }

    [Fact]
    public void Commented_out_keys_are_listed_in_the_file()
    {
        var raw = File.ReadAllText(AppSettingsAllPath);

        foreach (var (section, key) in CommentedOutKeys)
        {
            raw.Should().Contain($"// \"{key}\":", "'{0}:{1}' is listed as commented out", section, key);
            BuildConfig().GetSection(section)[key].Should().BeNull("'{0}:{1}' must stay out of the bound section", section, key);
        }
    }

    // The binder ignores unknown keys and defaults missing ones, so only comparing key sets catches drift.
    [Theory]
    [MemberData(nameof(DriftCases))]
    public void Json_keys_match_bindable_properties(string sectionPath, Type[] optionsTypes, string[] subSectionAllowlist)
    {
        var section = BuildConfig().GetSection(sectionPath);
        section.Exists().Should().BeTrue("'{0}' is listed as a drift case", sectionPath);

        var names = string.Join(" / ", optionsTypes.Select(o => o.Name));
        var jsonKeys = section.GetChildren()
            .Select(c => c.Key)
            .Except(subSectionAllowlist, StringComparer.OrdinalIgnoreCase)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);
        jsonKeys.UnionWith(CommentedOutKeys.Where(k => k.Section == sectionPath).Select(k => k.Key));

        // Obsolete keys are allowed but not required: some, like ShardKeyEnabled, are still read at runtime.
        var required = Keys(optionsTypes, includeObsolete: false);
        var permitted = Keys(optionsTypes, includeObsolete: true);

        var extra = jsonKeys.Except(permitted, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToArray();
        var absent = required.Except(jsonKeys, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToArray();

        extra.Should().BeEmpty("'{0}' carries keys with no bindable property on {1}: {2}", sectionPath, names, string.Join(", ", extra));
        absent.Should().BeEmpty("'{0}' is missing keys for bindable properties on {1}: {2}", sectionPath, names, string.Join(", ", absent));
    }

    [Theory]
    [MemberData(nameof(ContainerCases))]
    public void Container_sections_hold_exactly_the_expected_children(string containerPath, string[] expected)
    {
        var children = BuildConfig().GetSection(containerPath).GetChildren().Select(c => c.Key).ToArray();

        var extra = children.Except(expected, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToArray();
        var absent = expected.Except(children, StringComparer.OrdinalIgnoreCase).OrderBy(x => x).ToArray();

        extra.Should().BeEmpty("'{0}' holds sections no case checks: {1}", containerPath, string.Join(", ", extra));
        absent.Should().BeEmpty("'{0}' is missing sections: {1}", containerPath, string.Join(", ", absent));
    }

    [Theory]
    [MemberData(nameof(TopicCases))]
    public void Topic_entries_carry_a_name_and_only_bindable_keys(string topicsPath, Type optionsType)
    {
        var entries = BuildConfig().GetSection(topicsPath).GetChildren().ToArray();
        entries.Should().NotBeEmpty("'{0}' is listed as a topic case", topicsPath);

        var permitted = Keys([optionsType], includeObsolete: true);
        permitted.Add("Name");
        foreach (var entry in entries)
        {
            entry["Name"].Should().NotBeNullOrWhiteSpace("an entry without a Name is skipped at '{0}'", entry.Path);
            var extra = entry.GetChildren().Select(c => c.Key).Where(k => !permitted.Contains(k)).OrderBy(x => x).ToArray();
            extra.Should().BeEmpty("'{0}' carries keys with no bindable property on {1}: {2}", entry.Path, optionsType.Name, string.Join(", ", extra));
        }
    }

    private static HashSet<string> Keys(Type[] optionsTypes, bool includeObsolete) =>
        optionsTypes
            .SelectMany(o => BindableProperties(o, includeObsolete))
            .Select(prop => prop.Name)
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

    private static IConfiguration BuildConfig()
    {
        var stripped = StripJsoncComments(File.ReadAllText(AppSettingsAllPath));
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(stripped));
        return new ConfigurationBuilder().AddJsonStream(stream).Build();
    }

    // Line comments only; a `//` inside a string survives.
    private static string StripJsoncComments(string input)
    {
        var sb = new StringBuilder(input.Length);
        var inString = false;
        var escape = false;
        var inComment = false;
        for (var i = 0; i < input.Length; i++)
        {
            var c = input[i];
            if (inComment)
            {
                if (c == '\n')
                {
                    inComment = false;
                    sb.Append(c);
                }

                continue;
            }

            if (inString)
            {
                sb.Append(c);
                if (escape)
                {
                    escape = false;
                }
                else if (c == '\\')
                {
                    escape = true;
                }
                else if (c == '"')
                {
                    inString = false;
                }

                continue;
            }

            if (c == '"')
            {
                inString = true;
                sb.Append(c);
                continue;
            }

            if (c == '/' && i + 1 < input.Length && input[i + 1] == '/')
            {
                inComment = true;
                continue;
            }

            sb.Append(c);
        }

        return sb.ToString();
    }

    private static IEnumerable<PropertyInfo> BindableProperties(Type type, bool includeObsolete) =>
        type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.CanWrite)
            .Where(p => includeObsolete || p.GetCustomAttribute<ObsoleteAttribute>() is null)
            .Where(p => IsBindableType(p.PropertyType));

    // Delegates, Type, abstract classes and non-collection interfaces have no JSON form; they are set in code or through DI.
    private static bool IsBindableType(Type type)
    {
        var underlying = Nullable.GetUnderlyingType(type) ?? type;
        if (underlying.IsSubclassOf(typeof(Delegate)) || underlying == typeof(Type) || (underlying.IsAbstract && !underlying.IsInterface))
        {
            return false;
        }

        if (underlying.IsGenericType && BindableGenerics.Contains(underlying.GetGenericTypeDefinition()))
        {
            return true;
        }

        // A class with no public constructor that cannot be converted from a string (as a Uri is) cannot be made by the binder, so it is set in code only.
        if (underlying.IsClass && !underlying.IsArray && underlying.GetConstructors().Length == 0 && !TypeDescriptor.GetConverter(underlying).CanConvertFrom(typeof(string)))
        {
            return false;
        }

        return !underlying.IsInterface;
    }
}
