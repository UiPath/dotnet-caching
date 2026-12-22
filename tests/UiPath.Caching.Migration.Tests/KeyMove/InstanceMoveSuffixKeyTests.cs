using System.Text.RegularExpressions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A routed cache whose keys end with a fixed suffix ({callerKey}:{suffix}, such as orders:42:{suffix}). The registration is written the way an application would write it:
// a format with no parts, strict ownership predicates that read the whole key shape, and a verbatim RedisKey.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class InstanceMoveSuffixKeyTests(TwoServerFixture fixture)
{
    private const string Group = "g1";
    private const string Suffix = "v1tenant";
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const string GateRefused = "instance_gate_refused";
    private const string NodeListSettling = "start.node_list:view_changed";

    private static readonly (string Stage, int Flag)[] Forward =
    [
        (KeyMoveStates.Preparing, Copying),
        (KeyMoveStates.Copying, Copying),
        (KeyMoveStates.Copied, Copied),
    ];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void R1_a_suffix_registration_with_a_leading_wildcard_in_place_pattern_is_refused_before_any_scan()
    {
        var builder = new RouterBuilder().Add(Cache(Suffix));

        var act = () => builder.UseInstanceMove(Options(), moves => Groups(moves, "lib:", Move("lib:", Suffix, inPlacePattern: "*:" + Suffix))).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("*starts with a wildcard*");
    }

    [Theory]
    [InlineData("orders:*:" + Suffix, "*outside the application's namespace 'lib:'*")]
    [InlineData("lib:orders:*:" + Suffix, "*makes a key outside the application's namespace 'lib:'*")]
    public void R2_a_standard_key_outside_the_library_prefix_is_refused(string standardPattern, string message)
    {
        var builder = new RouterBuilder().Add(Cache(Suffix));
        var registration = Move("lib:", Suffix, format: new SuffixFormat(string.Empty, Suffix, standardPattern));

        var act = () => builder.UseInstanceMove(Options(), moves => Groups(moves, "lib:", registration)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage(message);
    }

    [Fact]
    public void W1_an_in_place_pattern_with_a_fixed_start_registers_and_the_router_builds()
    {
        var builder = new RouterBuilder().Add(Cache(Suffix));

        var setup = builder.UseInstanceMove(Options(), moves => Groups(moves, "lib:", Move("lib:", Suffix))).BuildKeyMove()!;

        var cache = setup.Caches.Should().ContainSingle().Subject;
        cache.InPlacePattern.Should().Be("orders:*:" + Suffix);
        cache.StandardPattern.Should().Be("lib:orders:*:" + Suffix);
        setup.Facts.InstanceMove(Group).Should().BeTrue();
    }

    [Fact]
    public async Task W1_the_start_gates_pass_with_both_sides_on_the_app_prefix_and_the_move_starts()
    {
        await using var fleet = await StartAsync(Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.AdvanceAsync(KeyMoveStates.Preparing);

        // The node list needs a window of stable views first, which refuses the first start; no other gate may.
        fleet.Alerts.Where(alert => alert.Code == GateRefused).Should().OnlyContain(alert => alert.Detail.Split(',', StringSplitOptions.None).All(reason => reason.StartsWith(NodeListSettling, StringComparison.Ordinal)), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Preparing);
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().HaveCount(3, "the keys are still on the source");
    }

    [Fact]
    public async Task W2_a_move_to_done_keeps_the_suffix_and_the_bytes_and_leaves_the_library_prefix_in_front()
    {
        await using var fleet = await StartAsync(Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var expected = Enumerable.Range(1, 3).Select(n => $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orders:{n}:{Suffix}").ToArray();
        var before = await RawAsync(TwoServerFixture.Src!, DataPattern(fleet));
        before.Keys.Should().BeEquivalentTo(expected, "the app's library cache keeps its keys under the app prefix and the library prefix, with the suffix last");

        await MoveToDoneAsync(fleet);

        var after = await RawAsync(TwoServerFixture.Dst!, DataPattern(fleet));
        after.Keys.Should().BeEquivalentTo(expected, fleet.Diagnostics());
        foreach (var (key, bytes) in before)
        {
            ((byte[]?)after[key]).Should().Equal((byte[]?)bytes, $"the value of {key} moves as it is");
        }

        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty("the drain removed the source copies");
        foreach (var node in new[] { 0, 1 })
        {
            foreach (var n in Enumerable.Range(1, 3))
            {
                (await fleet.Cache(node, Name(Suffix)).GetAsync($"orders:{n}", Ct)).Should().Be(Value(Suffix, n), fleet.Diagnostics());
            }
        }
    }

    [Fact]
    public async Task W2_keys_in_the_old_shape_without_the_library_prefix_are_not_the_moves_data_and_stop_its_start()
    {
        // The instance move scans the standard keys of both sides, so a key the old application wrote as orders:42:{suffix} is neither moved nor converted:
        // it lies under the connector prefix but outside the library prefix, so the source inventory counts it as a foreign key.
        await using var fleet = await StartAsync(Suffix);
        var old = $"{fleet.SourcePrefix}orders:42:{Suffix}";
        await using (var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!))
        {
            await src.GetDatabase().StringSetAsync(old, "old");
        }

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("source_inventory", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && ForeignSourceKeys().IsMatch(alert.Detail), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, old)).Should().ContainKey(old);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task W6_a_key_in_the_old_shape_with_an_expiry_stays_on_the_source_within_the_leftover_cap_and_the_move_completes(bool logKeyNames)
    {
        await using var fleet = await StartAsync(LeftoverSettings(1, logKeyNames: logKeyNames), Suffix);
        await WriteAsync(fleet, Suffix, 1, 2, 3);
        var old = $"{fleet.SourcePrefix}orders:42:{Suffix}";
        await WriteOldKeysAsync(TimeSpan.FromHours(1), old);

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, old)).Should().ContainKey(old).WhoseValue.Should().Be((RedisValue)"old", "a tolerated key is never copied, deleted or read");
        (await RawAsync(TwoServerFixture.Dst!, old)).Should().BeEmpty("the destination never receives a tolerated key");
        (await RawAsync(TwoServerFixture.Dst!, DataPattern(fleet))).Should().HaveCount(3);
        fleet.Alerts.Should().Contain(alert => alert.Code == "instance_leftovers_tolerated" && alert.Detail.StartsWith("in_place=1/1,in_place_no_ttl=0,", StringComparison.Ordinal), fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => alert.Code == "instance_leftovers_grew");
        fleet.Alerts.Any(alert => alert.Detail.Contains(old, StringComparison.Ordinal)).Should().Be(logKeyNames, "the names are logged only when asked for");
    }

    [Fact]
    public async Task W7_more_old_shaped_keys_than_the_leftover_cap_stop_the_start_with_their_own_reason()
    {
        await using var fleet = await StartAsync(LeftoverSettings(1), Suffix);
        var old = new[] { $"{fleet.SourcePrefix}orders:42:{Suffix}", $"{fleet.SourcePrefix}orders:43:{Suffix}" };
        await WriteOldKeysAsync(TimeSpan.FromHours(1), old);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("in_place_over_cap", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("in_place_over_cap:in_place=2/1,", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, $"{fleet.SourcePrefix}orders:*")).Should().ContainKeys(old);
    }

    [Fact]
    public async Task W8_an_old_shaped_key_without_an_expiry_stops_the_start_within_the_cap()
    {
        await using var fleet = await StartAsync(LeftoverSettings(1), Suffix);
        var old = $"{fleet.SourcePrefix}orders:42:{Suffix}";
        await WriteOldKeysAsync(null, old);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("in_place_no_ttl=1", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains("in_place=1/1,in_place_no_ttl=1,", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task W9_an_old_shaped_key_without_an_expiry_is_tolerated_when_the_expiry_is_not_required()
    {
        await using var fleet = await StartAsync(LeftoverSettings(1, requireExpiry: false), Suffix);
        await WriteAsync(fleet, Suffix, 1);
        var permanent = $"{fleet.SourcePrefix}orders:44:{Suffix}";
        await WriteOldKeysAsync(null, permanent);

        await MoveToDoneAsync(fleet);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Done, fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, permanent)).Should().ContainKey(permanent);
    }
    [Fact]
    public void W3_a_library_prefix_equal_to_the_fixed_start_is_refused_because_its_records_share_the_data_keyspace()
    {
        // The standard format makes orders:42:{suffix}, exactly the old shape, and the move's own records would sit under orders:mg: and orders:mx:.
        // Those records could never be taken for data, since the predicates read orders:<digits>, but the builder compares only the literal heads
        // of the patterns (GlobPatterns.MayOverlap), and 'orders:' is a head of the claim keyspace 'orders:mx:*'.
        var builder = new RouterBuilder().Add(Cache(Suffix));
        var registration = Move("orders:", Suffix, format: new SuffixFormat(string.Empty, Suffix, "orders:*:" + Suffix));

        var act = () => builder.UseInstanceMove(Options(), moves => Groups(moves, "orders:", registration)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("*can overlap the Redis move claim keyspace 'orders:mx:*'*");
    }

    [Fact]
    public async Task W4_a_key_that_ends_with_the_suffix_but_fails_ownership_is_never_moved_and_stops_the_source_start()
    {
        await using var fleet = await StartAsync(Suffix);
        await WriteAsync(fleet, Suffix, 1);
        var stray = $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orders:abc:{Suffix}";
        await using (var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!))
        {
            await src.GetDatabase().StringSetAsync(stray, "stray");
        }

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused && alert.Detail.Contains("source_inventory", StringComparison.Ordinal)));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && InvalidSourceKeys().IsMatch(alert.Detail), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
        (await RawAsync(TwoServerFixture.Src!, stray)).Should().ContainKey(stray);
        (await RawAsync(TwoServerFixture.Dst!, DataPattern(fleet))).Should().BeEmpty("nothing was copied");
    }

    [Fact]
    public async Task W5_two_caches_with_different_suffixes_in_one_group_each_move_only_their_own_keys()
    {
        const string other = "v2tenant";
        await using var fleet = await StartAsync(Suffix, other);
        await WriteAsync(fleet, Suffix, 1, 2);
        await WriteAsync(fleet, other, 1, 3);

        await MoveToDoneAsync(fleet);

        var after = await RawAsync(TwoServerFixture.Dst!, $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orders:*");
        after.Keys.Should().BeEquivalentTo(
            new[] { (1, Suffix), (2, Suffix), (1, other), (3, other) }.Select(entry => $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orders:{entry.Item1}:{entry.Item2}"),
            fleet.Diagnostics());
        (await RawAsync(TwoServerFixture.Src!, DataPattern(fleet))).Should().BeEmpty("the drain removed the source copies");
        foreach (var node in new[] { 0, 1 })
        {
            (await fleet.Cache(node, Name(Suffix)).GetAsync("orders:1", Ct)).Should().Be(Value(Suffix, 1));
            (await fleet.Cache(node, Name(other)).GetAsync("orders:1", Ct)).Should().Be(Value(other, 1));
            (await fleet.Cache(node, Name(Suffix)).GetAsync("orders:2", Ct)).Should().Be(Value(Suffix, 2));
            (await fleet.Cache(node, Name(other)).GetAsync("orders:3", Ct)).Should().Be(Value(other, 3));
            (await fleet.Cache(node, Name(Suffix)).GetAsync("orders:3", Ct)).Should().BeNull("the other cache's key is not this cache's");
            (await fleet.Cache(node, Name(other)).GetAsync("orders:2", Ct)).Should().BeNull("the other cache's key is not this cache's");
        }
    }

    private static string Name(string suffix) => "orders_" + suffix;

    // Every data key of the move's caches under the app and library prefixes.
    private static string DataPattern(InstanceMoveFleet fleet) => $"{fleet.SourcePrefix}{fleet.LibraryPrefix}orders:*";

    private static Item Value(string suffix, int n) => new($"{suffix}-{n}");

    private static async Task WriteAsync(InstanceMoveFleet fleet, string suffix, params int[] numbers)
    {
        foreach (var n in numbers)
        {
            (await fleet.Cache(0, Name(suffix)).SetAsync($"orders:{n}", Value(suffix, n), Ct)).Should().BeTrue(fleet.Diagnostics());
        }
    }

    private static async Task MoveToDoneAsync(InstanceMoveFleet fleet)
    {
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
    }

    // The keys of a pattern on a server with their values, through a connection of its own and no prefix.
    private static async Task<Dictionary<string, RedisValue>> RawAsync(string endpoint, string pattern)
    {
        await using var mux = await ConnectionMultiplexer.ConnectAsync(endpoint);
        var found = new Dictionary<string, RedisValue>(StringComparer.Ordinal);
        await foreach (var key in mux.GetServers()[0].KeysAsync(pattern: pattern))
        {
            found[key.ToString()] = await mux.GetDatabase().KeyTypeAsync(key) == RedisType.String ? await mux.GetDatabase().StringGetAsync(key) : RedisValue.Null;
        }

        return found;
    }

    private static void Groups(KeyMoveBuilder moves, string libraryPrefix, KeyMoveCacheRegistration registration) =>
        moves.UseLibraryKeyPrefix(libraryPrefix).AddGroup(Group).AddCache(registration);

    private static KeyMoveCacheRegistration Move(string library, string suffix, string? inPlacePattern = null, IStandardKeyFormat? format = null) => new()
    {
        Name = Name(suffix),
        Group = Group,
        InPlacePattern = inPlacePattern ?? $"orders:*:{suffix}",
        ParseInPlaceKey = key => Strip(key, string.Empty, suffix),
        OwnsInPlaceKey = key => Strip(key, string.Empty, suffix) is { } caller && CallerShape().IsMatch(caller),
        OwnsStandardKey = key => Strip(key, library, suffix) is { } caller && CallerShape().IsMatch(caller),
        StandardKeyFormat = format ?? new SuffixFormat(library, suffix, $"{library}orders:*:{suffix}"),
        SampleKey = "orders:1",
    };

    // The caller key of a key that starts with the lead and ends with the suffix, or null.
    private static string? Strip(string key, string lead, string suffix) =>
        key.StartsWith(lead, StringComparison.Ordinal) && key.EndsWith(":" + suffix, StringComparison.Ordinal) && key.Length >= lead.Length + suffix.Length + 1
            ? key[lead.Length..^(suffix.Length + 1)]
            : null;

    private static InstanceMoveOptions Options() => new()
    {
        Source = InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null),
        StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
        Groups = [Group],
        ClockRegressionBound = TimeSpan.Zero,
    };

    private static RouterCacheRegistration<Item> Cache(string suffix) => new()
    {
        Name = Name(suffix),
        Group = Group,
        Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = key => key + ":" + suffix,
    };

    [GeneratedRegex(@"^orders:\d+$", RegexOptions.CultureInvariant)]
    private static partial Regex CallerShape();

    [GeneratedRegex("source_inventory:invalid=[1-9]", RegexOptions.CultureInvariant)]
    private static partial Regex InvalidSourceKeys();

    [GeneratedRegex("source_inventory:invalid=0,foreign_source_keys=[1-9]", RegexOptions.CultureInvariant)]
    private static partial Regex ForeignSourceKeys();

    private static Dictionary<string, string> LeftoverSettings(int keys, bool requireExpiry = true, bool logKeyNames = false) => new(StringComparer.Ordinal)
    {
        ["InstanceMove:Leftovers:MaxInPlaceKeys"] = keys.ToString(System.Globalization.CultureInfo.InvariantCulture),
        ["InstanceMove:Leftovers:RequireExpiry"] = requireExpiry ? "true" : "false",
        ["InstanceMove:Leftovers:LogKeyNames"] = logKeyNames ? "true" : "false",
    };

    // Keys in the old shape, written by an application of an earlier build, with an expiry or none.
    private static async Task WriteOldKeysAsync(TimeSpan? expiry, params string[] keys)
    {
        await using var src = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        foreach (var key in keys)
        {
            await src.GetDatabase().StringSetAsync(key, "old", expiry is { } lifetime ? new Expiration(lifetime) : Expiration.Default);
        }
    }

    private Task<InstanceMoveFleet> StartAsync(params string[] suffixes) => StartAsync(null, suffixes);

    private Task<InstanceMoveFleet> StartAsync(IReadOnlyDictionary<string, string>? routerSettings, params string[] suffixes) => InstanceMoveFleet.StartAsync(
        fixture,
        new InstanceMoveFleet.FleetOptions
        {
            RouterSettings = routerSettings,
            SharedPrefix = true,
            Caches = [.. suffixes.Select(suffix => new InstanceMoveFleet.FleetCache(
                new RouterCacheRegistration<Item> { Name = Name(suffix), Group = Group, WithoutSource = true, RedisKey = key => key + ":" + suffix },
                library => Move(library, suffix)))],
        });

    // A format with no parts: the library prefix in front of the caller key and the suffix behind it.
    private sealed class SuffixFormat(string library, string suffix, string pattern) : IStandardKeyFormat
    {
        public IReadOnlyList<string> Parts => [];

        public string Format(string key, StandardKeyParts parts) => library + key + ":" + suffix;

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
        {
            parts = default;
            key = Strip(standardKey, library, suffix) ?? string.Empty;
            return key.Length > 0;
        }

        public string Pattern(StandardKeyParts parts) => pattern;
    }
}
