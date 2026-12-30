using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>What the empty check of one group leaves out of a destination, for caches the builder accepted, under a layout that leads with the affix.</summary>
public sealed class InstanceMoveGroupRegistrationTests
{
    private const string Moving = "g1";
    private const string Finished = "g2";
    private const string Prefix = "lib:";
    private const string Unowned = "unowned_standard_keys";
    private const string Stream = "lib:st:router:items";
    private static readonly RedisStandardKeyFormat Shared = new(RedisKeyFormat.Colon, "lib:n", "rows", "version", "cache");

    [Theory]
    [InlineData("lib:n:queue:1", "set", null)]
    [InlineData("lib:n:queue:1", "string", Unowned)]
    [InlineData("lib:n:queue:1", "list", Unowned)]
    [InlineData("lib:n:other:1", "set", Unowned)]
    [InlineData("lib:mg:{g2}:state", "set", Unowned)]
    public async Task A_standard_set_of_another_group_is_left_out_and_no_other_invalid_key_is(string key, string type, string? reason) =>
        (await ReasonAsync([Of("queue", Finished, KeyMoveKind.Set)], key, type, writesStandard: true)).Should().Be(reason);

    // The set client of an instance move writes the router's key on both servers.
    [Theory]
    [InlineData("q:queue:1", null)]
    [InlineData("lib:n:queue:1", Unowned)]
    public async Task A_set_is_known_by_the_layout_its_client_writes(string key, string? reason) =>
        (await ReasonAsync([Of("queue", Finished, KeyMoveKind.Set)], key, "set")).Should().Be(reason);

    [Theory]
    [InlineData(true, "lib:n:queue:1", Unowned)]
    [InlineData(false, "q:queue:1", "standard_keys:1")]
    public async Task A_set_of_the_moving_group_still_counts(bool writesStandard, string key, string reason) =>
        (await ReasonAsync([Of("queue", Moving, KeyMoveKind.Set)], key, "set", writesStandard)).Should().Be(reason);

    [Theory]
    [InlineData("String")]
    [InlineData("Hash")]
    [InlineData("Set")]
    public async Task A_set_counts_while_the_claim_of_another_cache_on_its_name_is_not_settled(string kind) =>
        (await ReasonAsync([Of("queue", Finished, KeyMoveKind.Set, "same", _ => true), Of("open", Moving, Enum.Parse<KeyMoveKind>(kind), "same", _ => throw new FormatException())], "lib:n:same:1", "set", writesStandard: true)).Should().Be(Unowned);

    [Theory]
    [InlineData("String", "string")]
    [InlineData("Hash", "string")]
    [InlineData("Set", "string")]
    [InlineData("String", "hash")]
    [InlineData("Hash", "hash")]
    public async Task A_key_counts_while_the_claim_of_another_cache_on_its_name_is_not_settled(string kind, string type) =>
        (await ReasonAsync([Of("done", Finished, type == "hash" ? KeyMoveKind.Hash : KeyMoveKind.String, "same", _ => true), Of("open", Moving, Enum.Parse<KeyMoveKind>(kind), "same", _ => throw new FormatException())], "lib:n:same:1", type)).Should().Be(Unowned);

    [Theory]
    [InlineData("String", "set")]
    [InlineData("Hash", "set")]
    [InlineData("Hash", "string")]
    [InlineData("String", "string")]
    public async Task A_key_counts_while_the_format_of_another_cache_fails_to_read_it(string kind, string type)
    {
        const string key = "lib:n:same:1";
        var done = Of("done", Finished, type == "set" ? KeyMoveKind.Set : KeyMoveKind.String, "same", _ => true);

        (await ReasonAsync([done, Of("open", Moving, Enum.Parse<KeyMoveKind>(kind), "same", _ => true, unreadable: key)], key, type, writesStandard: true)).Should().Be(Unowned);
        (await ReasonAsync([done, Of("open", Moving, Enum.Parse<KeyMoveKind>(kind), "apart", unreadable: key)], key, type, writesStandard: true)).Should().BeNull("the scan pattern of that cache does not cover the key");
    }

    // Every set of a group is asked about each key that any pattern of the group finds.
    [Theory]
    [InlineData("q:queue:1", null)]
    [InlineData("q:open:1", "standard_keys:1")]
    public async Task A_key_map_that_fails_claims_only_what_its_own_pattern_covers(string key, string? reason)
    {
        var open = Of("open", Finished, KeyMoveKind.Set, parse: _ => throw new FormatException());

        (await ReasonAsync([Of("queue", Finished, KeyMoveKind.Set), open], key, "set")).Should().Be(reason);
    }

    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    [InlineData("set")]
    public async Task A_key_another_cache_excludes_by_its_predicate_is_left_out(string type)
    {
        var kind = type switch { "hash" => KeyMoveKind.Hash, "set" => KeyMoveKind.Set, _ => KeyMoveKind.String };

        (await ReasonAsync([Of("done", Finished, kind, "same", _ => true), Of("text", Moving, KeyMoveKind.String, "same", _ => false), Of("hash", Moving, KeyMoveKind.Hash, "same", _ => false)], "lib:n:same:1", type, writesStandard: true)).Should().BeNull();
    }

    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    [InlineData("set")]
    public async Task A_key_of_a_layout_that_caches_of_every_type_and_group_share_is_left_out(string type)
    {
        static KeyMoveCacheRegistration Part(string name, string group, KeyMoveKind kind) => Of(name, group, kind, format: Shared);
        KeyMoveCacheRegistration[] caches =
        [
            Part("string", Finished, KeyMoveKind.String), Part("hash", Finished, KeyMoveKind.Hash), Part("set", Finished, KeyMoveKind.Set),
            Part("text", Moving, KeyMoveKind.String), Part("map", Moving, KeyMoveKind.Hash), Part("queue", Moving, KeyMoveKind.Set),
        ];

        (await ReasonAsync(caches, Shared.Format("1", new StandardKeyParts(Shared.Parts, "v1", type)), type, writesStandard: true)).Should().BeNull();
    }

    [Theory]
    [InlineData(Finished, null)]
    [InlineData(Moving, null)]
    [InlineData("", "standard_keys:1")]
    [InlineData(Moving + "," + Finished, "standard_keys:1")]
    public async Task A_stream_on_the_destination_is_left_out_when_one_registered_group_alone_uses_it(string groups, string? reason)
    {
        var (parts, composer) = PartsOf(WithRest([]), StreamsOf(groups));

        var inventory = await ReadAsync(parts, composer, RecordSide.Dst, Stream, "stream");

        InstanceMoveGates.DestinationNotEmpty(inventory, Moving, allowStreams: true, otherGroups: [Finished])?.Reason.Should().Be(reason);
        (InstanceMoveGates.DestinationNotEmpty(inventory, Moving, allowStreams: true, otherGroups: [Finished]) is null).Should().Be(reason is null);
        inventory.Streams.Should().Be(1);
    }

    [Fact]
    public async Task A_group_alone_in_the_move_receives_every_stream_of_its_caches_as_before()
    {
        var (parts, composer) = PartsOf(WithRest([]), StreamsOf(Moving));

        parts.ReceivingStreams(Moving).Should().Equal(Stream);
        InstanceMoveGates.DestinationNotEmpty(await ReadAsync(parts, composer, RecordSide.Dst, Stream, "stream"), Moving, allowStreams: true).Should().BeNull();
    }

    [Theory]
    [InlineData("Set", true)]
    [InlineData("Set", false)]
    [InlineData("String", true)]
    public async Task A_stream_whose_name_a_cache_claims_too_is_no_groups_own(string kind, bool source)
    {
        var claiming = Of("claims", Moving, Enum.Parse<KeyMoveKind>(kind), inPlaceHead: "lib:st:router:");
        var (parts, composer) = PartsOf(WithRest([claiming]), StreamsOf(Finished));

        var inventory = await ReadAsync(parts, composer, source ? RecordSide.Src : RecordSide.Dst, Stream, "stream");

        (inventory.Streams, inventory.StreamsByGroup.Count).Should().Be((1, 0));
    }

    [Theory]
    [InlineData(Finished, 1)]
    [InlineData("", 0)]
    [InlineData(Moving + "," + Finished, 0)]
    public async Task A_stream_on_the_source_is_counted_for_the_one_group_that_uses_it(string groups, long count)
    {
        var (parts, composer) = PartsOf(WithRest([]), StreamsOf(groups));

        var inventory = await ReadAsync(parts, composer, RecordSide.Src, Stream, "stream");

        (inventory.Streams, inventory.StreamsByGroup.GetValueOrDefault(Finished)).Should().Be((1, count));
    }

    [Theory]
    [InlineData("lib:n:queue:1", "set", 1, 1)]
    [InlineData("lib:n:queue:1", "list", 1, 0)]
    [InlineData("lib:n:other:1", "set", 0, 0)]
    public async Task A_standard_set_on_the_source_is_counted_for_the_group_of_its_cache(string key, string type, long invalid, long count)
    {
        var (parts, composer) = PartsOf(WithRest([WritingStandard(Of("queue", Finished, KeyMoveKind.Set))]), StreamsOf(string.Empty));

        var inventory = await ReadAsync(parts, composer, RecordSide.Src, key, type);

        (inventory.Invalid, inventory.InvalidSetsByGroup.GetValueOrDefault(Finished)).Should().Be((invalid, count));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_standard_set_on_the_source_is_no_groups_own_while_a_cache_may_have_an_in_place_key_of_its_name(bool fails)
    {
        var inPlace = Of("text", Moving, KeyMoveKind.String, inPlaceHead: "lib:n:queue:", ownsInPlace: _ => fails ? throw new FormatException() : true);
        var (parts, composer) = PartsOf(WithRest([WritingStandard(Of("queue", Finished, KeyMoveKind.Set, owns: _ => true)), inPlace]), StreamsOf(string.Empty));

        var inventory = await ReadAsync(parts, composer, RecordSide.Src, "lib:n:queue:1", "set");

        (inventory.Invalid, inventory.InvalidSetsByGroup.Count, inventory.SetsByGroup.Count).Should().Be((1, 0, 0));
    }

    private static KeyMoveCacheRegistration Of(string name, string group, KeyMoveKind kind, string? keyspace = null, Func<string, bool>? owns = null, RedisStandardKeyFormat? format = null, string? unreadable = null, string? inPlaceHead = null, Func<string, bool>? ownsInPlace = null, Func<string, string?>? parse = null) => new()
    {
        Name = name,
        Group = group,
        Kind = kind,
        InPlacePattern = (inPlaceHead ?? $"q:{name}:") + "*",
        ParseInPlaceKey = parse ?? (key => key.StartsWith(inPlaceHead ?? $"q:{name}:", StringComparison.Ordinal) ? key[(inPlaceHead ?? $"q:{name}:").Length..] : null),
        OwnsInPlaceKey = ownsInPlace,
        StandardKeyFormat = unreadable is null ? FormatOf(keyspace ?? name, format) : new FailingFormat(FormatOf(keyspace ?? name, format), unreadable),
        Parts = format is null ? default : new StandardKeyParts(format.Parts, null, name),
        Version = format is null ? null : () => "v1",
        OwnsStandardKey = owns,
        InPlaceKeysHaveNoVersion = true,
    };

    private static RedisStandardKeyFormat FormatOf(string keyspace, RedisStandardKeyFormat? format) => format ?? new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", keyspace);

    private static string StandardKeyOf(KeyMoveCacheRegistration cache, string key) =>
        cache.StandardKeyFormat.Format(key, cache.StandardKeyFormat.Parts.Count == 0 ? default : new StandardKeyParts(cache.StandardKeyFormat.Parts, "v1", cache.Parts[1]));

    // A set cache whose router key is the standard key, as it is after a key move.
    private static KeyMoveCacheRegistration WritingStandard(KeyMoveCacheRegistration cache)
    {
        var head = StandardKeyOf(cache, string.Empty);
        return new()
        {
            Name = cache.Name,
            Group = cache.Group,
            Kind = cache.Kind,
            InPlacePattern = head + "*",
            ParseInPlaceKey = key => key.StartsWith(head, StringComparison.Ordinal) ? key[head.Length..] : null,
            OwnsInPlaceKey = cache.OwnsStandardKey,
            StandardKeyFormat = cache.StandardKeyFormat,
            Parts = cache.Parts,
            Version = cache.Version,
            OwnsStandardKey = cache.OwnsStandardKey,
            InPlaceKeysHaveNoVersion = true,
        };
    }

    // The stream of one cache, for each of the groups named.
    private static InstanceStreams StreamsOf(string groups) =>
        new(groups.Split(',', StringSplitOptions.RemoveEmptyEntries).ToDictionary(group => group, group => new InstanceStreams.Streams([Stream], [], [group + "-items"]), StringComparer.Ordinal), "lib:st:");

    private static KeyMoveCacheRegistration[] WithRest(KeyMoveCacheRegistration[] caches) =>
        [.. caches, Of("rest-moving", Moving, KeyMoveKind.String), Of("rest-finished", Finished, KeyMoveKind.String)];

    // Why the start of the moving group refuses a destination that holds the key alone, or null when it does not.
    private static async Task<string?> ReasonAsync(KeyMoveCacheRegistration[] caches, string key, string type, bool writesStandard = false)
    {
        caches = WithRest(caches);
        if (writesStandard)
        {
            caches = [.. caches.Select(cache => cache.Kind == KeyMoveKind.Set ? WritingStandard(cache) : cache)];
        }

        var (parts, composer) = PartsOf(caches, StreamsOf(string.Empty));
        var inventory = await ReadAsync(parts, composer, RecordSide.Dst, key, type);

        InstanceMoveGates.DestinationNotEmpty(inventory, Moving, allowStreams: false).Should().NotBeNull("a move of one group counts the key");
        return InstanceMoveGates.DestinationNotEmpty(inventory, Moving, allowStreams: false, otherGroups: [Finished], otherCaches: caches.Where(cache => cache.Group == Finished).Select(cache => cache.Name).ToHashSet())?.Reason;
    }

    // What the host gives the gates for the caches.
    private static (InstanceGateParts Parts, KeyComposer? Composer) PartsOf(KeyMoveCacheRegistration[] caches, InstanceStreams streams)
    {
        var stages = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0));
        var builder = new KeyMoveBuilder().UseLibraryKeyPrefix(Prefix).AddGroup(Moving).AddGroup(Finished);
        foreach (var cache in caches)
        {
            builder.AddCache(cache);
        }

        var routed = caches.ToDictionary(cache => cache.Name, cache => new RoutedEntry(cache.Group, k => cache.InPlacePattern.StartsWith("q:", StringComparison.Ordinal) ? $"q:{cache.Name}:{k}" : StandardKeyOf(cache, k), null), StringComparer.Ordinal);
        var setup = builder.Build(stages, routed, read => read(), instanceGroups: new HashSet<string> { Moving, Finished });
        var parts = InstanceMoveHost.GatesOf(
            new InstanceHostOptions(new InstanceMoveSpec([Moving, Finished], null!, stages), null!, RedisReadFrom.Master, "app", new UnknownTopics(), new UnknownTopics(), Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance),
            new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(), true, streams),
            setup.KeySpace,
            ("s:", "d:"),
            (null!, null!),
            new CapabilitySnapshot(null, null!, null!),
            _ => throw new InvalidOperationException("no probe in this row"),
            setup.Caches,
            composer: setup.Composer);
        return (parts, setup.Composer);
    }

    // The inventory of a server that holds the key alone.
    private static Task<InstanceInventory> ReadAsync(InstanceGateParts parts, KeyComposer? composer, RecordSide side, string key, string type)
    {
        var primary = new ScriptedPrimary(new IPEndPoint(IPAddress.Loopback, 6379));
        primary.Databases[0] = new() { [key] = type };
        var receiving = side == RecordSide.Dst ? parts.ReceivingStreams(Moving).ToHashSet(StringComparer.Ordinal) : null;
        return InstanceInventoryScopeTests.ReadAsync(primary, side, connectorPrefix: string.Empty, registration: parts.Registration, receiving: receiving, composer: composer);
    }

    // A format of the application, which does not say whether a key it cannot read is in its keyspace.
    private sealed class FailingFormat(IStandardKeyFormat inner, string unreadable) : IStandardKeyFormat
    {
        public IReadOnlyList<string> Parts => inner.Parts;

        public string Format(string key, StandardKeyParts parts) => inner.Format(key, parts);

        public string Pattern(StandardKeyParts parts) => inner.Pattern(parts);

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts) =>
            standardKey == unreadable ? throw new FormatException() : inner.TryParse(standardKey, out key, out parts);
    }
}
