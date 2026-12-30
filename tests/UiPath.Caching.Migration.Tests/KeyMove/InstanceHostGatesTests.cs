using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The gate facts the host derives from the router: the bound as configured, the broadcast kind of each side, and the maintainer patterns of every stream key.
public sealed class InstanceHostGatesTests
{
    private const string Group = "g1";
    private static readonly (string Source, string Destination) Prefixes = ("{s}:", "d:");

    [Fact]
    public void The_host_passes_the_bound_as_configured_and_an_unknown_topic_as_an_unknown_broadcast()
    {
        var parts = Parts(Options(bound: null));

        parts.ClockRegressionBound.Should().BeNull("an absent bound refuses every approval");
        parts.Broadcast.Should().Be(new InstanceMoveBroadcast(InstanceBroadcast.Unknown, InstanceBroadcast.Unknown, true, false));
        parts.Settings.ForeignSourceKeyListingMaxBytes.Should().Be(3);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void The_host_passes_whether_the_destination_clears_on_a_gap(bool clears)
    {
        var parts = Parts(Options(TimeSpan.Zero) with { DestinationClearsOnGap = clears });

        parts.Broadcast.ClearsOnGap.Should().Be(clears);
    }

    [Theory]
    [InlineData("no_layered_caches", false)]
    [InlineData("defaults", true)]
    [InlineData("memory_only_caches_too", false)]
    [InlineData("no_clear_on_reconnect", false)]
    [InlineData("no_monitor", false)]
    [InlineData("no_library_monitor", false)]
    [InlineData("monitor_on_the_caches_only", true)]
    public void A_destination_clears_on_a_gap_only_when_its_layered_caches_clear_on_a_monitored_reconnect(string setup, bool clears)
    {
        var (layered, memoryOnly, options, cache) = setup switch
        {
            "no_layered_caches" => (false, false, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "defaults" => (true, false, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "memory_only_caches_too" => (true, true, new InMemoryRedisCacheOptions(), new CacheOptions()),
            "no_clear_on_reconnect" => (true, false, new InMemoryRedisCacheOptions { ClearLocalOnReconnect = false }, new CacheOptions()),
            "no_monitor" => (true, false, new InMemoryRedisCacheOptions { ConnectionMonitorEnabled = false }, new CacheOptions()),
            "no_library_monitor" => (true, false, new InMemoryRedisCacheOptions(), new CacheOptions { ConnectionMonitorEnabled = false }),
            _ => (true, false, new InMemoryRedisCacheOptions { ConnectionMonitorEnabled = true }, new CacheOptions { ConnectionMonitorEnabled = false }),
        };

        InstanceMoveHost.ClearsOnGap(layered, memoryOnly, options, cache).Should().Be(clears);
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData("d:st:*", true)]
    [InlineData("st:*", false)]
    [InlineData("d:st:a", false)]
    [InlineData("d:other:*", false)]
    public void Every_stream_key_of_the_group_must_match_the_destination_pattern_without_its_prefix(string? written, bool matches)
    {
        var maintainer = InstanceMoveHost.MaintainerOf(Options(TimeSpan.Zero) with { DestinationStreamPattern = written }, Streams(), Prefixes);

        (maintainer(Group).Check() is null).Should().Be(matches);
    }

    [Theory]
    [InlineData("tenant\\[1\\]:st:*", true)]
    [InlineData("tenant[1]:st:*", false)]
    [InlineData("tenant\\[1\\]:other:*", false)]
    public void A_written_pattern_names_a_destination_prefix_with_glob_characters_escaped(string written, bool matches)
    {
        var maintainer = InstanceMoveHost.MaintainerOf(Options(TimeSpan.Zero) with { DestinationStreamPattern = written }, Streams(), (string.Empty, "tenant[1]:"));

        (maintainer(Group).CheckDestination() is null).Should().Be(matches);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("d:other:*")]
    public void With_broadcast_off_a_group_holds_no_stream_so_its_maintainer_pattern_is_not_checked(string? written)
    {
        var streams = InstanceStreams.Of([Group], new Dictionary<string, RoutedEntry>(StringComparer.Ordinal), new CacheOptions { KeyNamespace = "app", BroadcastEnabled = false });
        streams.KeysOf(Group).Should().BeEmpty();

        var maintainer = InstanceMoveHost.MaintainerOf(Options(TimeSpan.Zero) with { DestinationStreamPattern = written }, streams, Prefixes);

        maintainer(Group).Check().Should().BeNull();
    }

    [Fact]
    public void With_broadcast_on_a_source_maintainer_outside_the_group_streams_is_still_refused()
    {
        var options = Options(TimeSpan.Zero);
        options = options with { Move = options.Move with { SourceMaintainerSearchPattern = "s:other:*" } };

        var maintainer = InstanceMoveHost.MaintainerOf(options, Streams(), Prefixes);

        maintainer(Group).Check().Should().Be(new GateFailure("instance.maintainer_pattern", "source_pattern"));
    }

    [Fact]
    public void The_streams_of_a_moved_group_are_held_until_its_first_acknowledgement_tells_whether_the_move_lasts()
    {
        var streams = Streams();
        streams.Rearm();

        streams.Hold.HoldsStream("st:a").Should().BeTrue("a maintainer may run before the state is read");
        streams.Hold.HoldsStream("st:other").Should().BeFalse();

        streams.Acknowledge(Group, InstanceStates.Acted(KeyMoveStates.Done, 9));

        streams.Hold.HoldsStream("st:a").Should().BeFalse("a move that is over holds nothing");
    }

    [Fact]
    public void A_library_start_judges_the_departed_nodes_again_so_a_node_that_came_back_holds_its_group()
    {
        var streams = Streams();
        streams.Rearm();
        streams.Hold.UpdateDeparted(["consumer-1"]);
        streams.Hold.Holds("st:a", "consumer-1").Should().BeFalse("the earlier attempt judged that node departed");

        streams.Rearm();

        streams.Hold.Holds("st:a", "consumer-1").Should().BeTrue("it may be back, and this attempt has not judged the list");
    }

    [Fact]
    public void A_node_whose_library_never_starts_holds_no_stream_so_its_maintainer_works_as_it_does_without_a_move()
    {
        var streams = Streams();

        streams.Hold.HoldsStream("st:a").Should().BeFalse("nothing arms the hold until a library start");
        streams.Hold.HoldsStream("st:b").Should().BeFalse();
    }

    [Fact]
    public void A_group_that_neither_instance_holds_a_move_record_for_lets_go_of_its_streams()
    {
        var streams = Streams();
        streams.Rearm();

        streams.Hold.HoldsStream("st:b").Should().BeTrue();
        streams.Release(Group, 1);

        streams.Hold.HoldsStream("st:b").Should().BeFalse();

        streams.Acknowledge(Group, InstanceStates.Acted(KeyMoveStates.Preparing, 3));
        streams.Hold.HoldsStream("st:b").Should().BeTrue("a move that starts holds them again");
    }
    [Fact]
    public void A_library_start_holds_the_streams_again_that_an_earlier_attempt_let_go()
    {
        var streams = Streams();
        streams.Acknowledge(Group, InstanceStates.Acted(KeyMoveStates.Done, 9));
        streams.Hold.HoldsStream("st:a").Should().BeFalse();

        streams.Rearm();

        streams.Hold.HoldsStream("st:a").Should().BeTrue("another node may have started a move meanwhile");
        streams.Acknowledge(Group, InstanceStates.Acted(KeyMoveStates.Done, 9));
        streams.Hold.HoldsStream("st:a").Should().BeFalse("a fresh acknowledgement lets them go again");
    }

    [Fact]
    public void A_library_start_lets_go_of_a_groups_streams_only_on_rules_stamped_with_a_read_of_its_own_attempt()
    {
        var done = InstanceStates.Acted(KeyMoveStates.Done, 9);
        var reads = 4L;
        var streams = Streams();
        streams.ReadsOf = _ => reads;
        streams.Rearm();

        var acknowledged = streams.Acknowledge(Group, done with { Reads = 4 });
        streams.Release(Group, 4);

        acknowledged.Should().BeFalse("the rules stand on a read an earlier attempt made, so the acknowledgement waits");
        streams.Hold.HoldsStream("st:a").Should().BeTrue("neither path releases from a cached state");

        reads++;

        streams.Acknowledge(Group, done with { Reads = 4 }).Should().BeFalse("a read made since does not vouch for rules evaluated before it");
        streams.Release(Group, 4);
        streams.Hold.HoldsStream("st:a").Should().BeTrue("the monitor's count is not the one the rules stand on");

        streams.Acknowledge(Group, done with { Reads = 5 }).Should().BeTrue();
        streams.Hold.HoldsStream("st:a").Should().BeFalse("rules evaluated from a read of this attempt let them go");
        streams.Rearm();
        streams.Release(Group, 5);
        streams.Hold.HoldsStream("st:a").Should().BeTrue("the next start waits for its own read again");
        streams.Release(Group, 6);
        streams.Hold.HoldsStream("st:a").Should().BeFalse();
    }

    [Fact]
    public void A_move_that_lasts_holds_the_streams_whatever_the_reads_are()
    {
        var streams = Streams();
        streams.ReadsOf = _ => 0;
        streams.Rearm();

        streams.Acknowledge(Group, InstanceStates.Acted(KeyMoveStates.Preparing, 3)).Should().BeTrue();

        streams.Hold.HoldsStream("st:a").Should().BeTrue();
    }

    [Theory]
    [InlineData("st:a*", false)]
    [InlineData("st:*", false)]
    [InlineData("*", true)]
    [InlineData("other:*", true)]
    public void A_scan_pattern_that_stays_in_the_namespace_starts_whichever_of_the_streams_it_covers(string written, bool outside)
    {
        var options = new RedisStreamsTopicOptions { MaintainerSearchPattern = written };

        (RouterServiceCollectionExtensions.StreamPatternOutsideNamespace(options, new CacheOptions { KeyNamespace = "ns" }, string.Empty, Streams()) is not null).Should().Be(outside);
    }

    [Theory]
    [InlineData("*", true)]
    [InlineData("other:*", true)]
    [InlineData("st:*", false)]
    public void A_scan_pattern_is_held_to_the_namespace_even_when_no_moving_cache_has_a_topic(string written, bool outside)
    {
        var options = new RedisStreamsTopicOptions { MaintainerSearchPattern = written };
        var noStreams = new InstanceStreams(new Dictionary<string, InstanceStreams.Streams>(StringComparer.Ordinal) { [Group] = new([], [], []) }, "st:");

        (RouterServiceCollectionExtensions.StreamPatternOutsideNamespace(options, new CacheOptions { KeyNamespace = "ns" }, string.Empty, noStreams) is not null).Should().Be(outside);
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    public void A_pub_sub_destination_clears_on_its_own_subscription_gap_and_another_transport_only_while_monitored(bool pubSub, bool monitored, bool clears)
    {
        var services = new ServiceCollection();
        services.AddSingleton(Microsoft.Extensions.Options.Options.Create(new CacheOptions { ConnectionMonitorEnabled = monitored }));
        if (pubSub)
        {
            services.AddSingleton<RedisPubSubTopicProvider>(_ => throw new InvalidOperationException("Only its registration is read."));
        }

        using var provider = services.BuildServiceProvider();

        RouterServiceCollectionExtensions.DestinationClearsOnGap(provider).Should().Be(clears);
    }

    [Fact]
    public void A_custom_stream_key_strategy_is_refused_for_the_named_destination_maintainer_since_the_hold_names_the_default_streams()
    {
        RouterServiceCollectionExtensions.CustomStreamKeyStrategyRefusal(new RedisStreamsTopicOptions { RedisStreamKeyStrategy = new FixedStrategy("st:") }).Should().Contain("RedisStreamKeyStrategy");
        RouterServiceCollectionExtensions.CustomStreamKeyStrategyRefusal(new RedisStreamsTopicOptions()).Should().BeNull();
    }

    [Fact]
    public void A_topic_override_that_reads_what_its_configured_entry_set_is_refused_too()
    {
        var settings = new Dictionary<string, string?> { ["Topics:0:Name"] = "orders", ["Topics:0:MaxLength"] = "77" };
        var section = Microsoft.Extensions.Configuration.MemoryConfigurationBuilderExtensions.AddInMemoryCollection(new Microsoft.Extensions.Configuration.ConfigurationBuilder(), settings).Build().GetSection("Topics");
        var topics = new PerTopicOptionsRegistry<RedisStreamsTopicOptions>(section);
        topics.Configure("orders", options =>
        {
            if (options.MaxLength == 77)
            {
                options.RedisStreamKeyStrategy = new FixedStrategy("st:");
            }
        });

        RouterServiceCollectionExtensions.CustomStreamKeyStrategyRefusal(new RedisStreamsTopicOptions(), topics).Should().NotBeNull("the entry is bound before the code runs");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void A_custom_stream_key_strategy_set_for_one_topic_is_refused_too(bool overridden, bool refused)
    {
        var topics = new PerTopicOptionsRegistry<RedisStreamsTopicOptions>(new Microsoft.Extensions.Configuration.ConfigurationBuilder().Build().GetSection("Topics"));
        topics.Configure("items", options => options.MaxLength = 10);
        if (overridden)
        {
            topics.Configure("orders", options => options.RedisStreamKeyStrategy = new FixedStrategy("st:"));
        }

        (RouterServiceCollectionExtensions.CustomStreamKeyStrategyRefusal(new RedisStreamsTopicOptions(), topics) is not null).Should().Be(refused);
    }

    [Theory]
    [InlineData(false, false, false, false)]
    [InlineData(false, true, false, false)]
    [InlineData(true, false, true, true)]
    [InlineData(true, true, true, true)]
    [InlineData(false, false, true, false)]
    public void The_source_exempts_the_keys_of_a_maintainer_only_when_one_sweeps_it(bool named, bool declared, bool sourceIsApplication, bool exempts)
    {
        var application = Substitute.For<IRedisConnector>();
        var source = sourceIsApplication ? application : Substitute.For<IRedisConnector>();
        var services = new ServiceCollection();
        services.AddSingleton(application);
        services.AddSingleton(Microsoft.Extensions.Options.Options.Create(new RedisCacheOptions()));
        services.AddSingleton(Microsoft.Extensions.Options.Options.Create(new CacheOptions { KeyNamespace = "ns" }));
        services.AddSingleton(Microsoft.Extensions.Options.Options.Create(new RedisStreamsTopicOptions { Enabled = true }));
        services.AddSingleton<RedisStreamsTopicProvider>(_ => throw new InvalidOperationException("Only its registration is read."));
        using var provider = services.BuildServiceProvider();
        var move = new InstanceMoveSpec([Group], source, null!, declared ? "*" : null) { Destination = named ? Substitute.For<IRedisConnector>() : application };

        var keys = RouterServiceCollectionExtensions.SourceMaintainerKeys(provider, move);

        (keys is not null).Should().Be(exempts);
    }

    [Fact]
    public void A_set_whose_ownership_predicates_exclude_a_key_does_not_claim_it_but_a_predicate_that_throws_does()
    {
        static KeyMoveCache Set(Func<string, bool>? inPlace, Func<string, bool>? standard) => new("queue", Group, false, false, false, null, "q:*", key => "q:" + key, key => key.StartsWith("q:", StringComparison.Ordinal) ? key[2..] : null, "std:*", key => "std:" + key, _ => null, OwnsInPlace: inPlace, OwnsStandard: standard, Kind: KeyMoveKind.Set);

        InstanceKeyRegistration.SetClaims([Set(_ => false, _ => false)], [Group])("q:lock").Should().BeFalse("the set excludes the key by its ownership predicate");
        InstanceKeyRegistration.SetClaims([Set(key => key != "q:lock", null)], [Group])("q:lock").Should().BeFalse();
        InstanceKeyRegistration.SetClaims([Set(key => key == "q:lock", null)], [Group])("q:lock").Should().BeTrue();
        InstanceKeyRegistration.SetClaims([Set(_ => throw new InvalidOperationException("no"), null)], [Group])("q:lock").Should().BeTrue("a predicate that cannot say leaves the key claimed");
    }
    [Fact]
    public void A_registered_set_that_cannot_say_whether_it_owns_a_key_claims_it_and_an_unclaimed_key_is_asked_once_per_side()
    {
        var inPlace = 0;
        var standard = 0;
        static KeyMoveCache Set(Func<string, string?> parseInPlace, Func<string, string?> parseStandard) => new("queue", Group, false, false, false, null, "q:*", key => "q:" + key, parseInPlace, "std:*", key => "std:" + key, parseStandard, Kind: KeyMoveKind.Set);

        InstanceKeyRegistration.ClaimedBySet([Set(_ => throw new InvalidOperationException("no"), _ => null)], "q:lock").Should().BeTrue("a parser that throws leaves the key claimed, as the inventory reads it");
        InstanceKeyRegistration.ClaimedBySet([Set(key => { inPlace++; return null; }, key => { standard++; return null; })], "z:lock").Should().BeFalse();

        (inPlace, standard).Should().Be((1, 1));
    }
    [Fact]
    public void The_quarantine_keys_probed_for_claims_are_only_those_of_the_streams_the_maintainer_scans()
    {
        var keys = new MaintainerKeys("lock", stream => "q$" + stream + "$", (_, stream) => stream.StartsWith("scanned:", StringComparison.Ordinal));

        RouterServiceCollectionExtensions.MaintainerProbeKeys(keys, ["scanned:a", "other:b"], string.Empty).Should().Equal("lock", "q$scanned:a$");
    }
    [Fact]
    public void A_moved_sets_key_map_that_claims_a_key_keeps_it_from_being_the_maintainers()
    {
        static KeyMoveCache Set(string name, string group, KeyMoveKind kind) => new(name, group, false, false, false, null, "q:*", key => "q:" + key, key => key.StartsWith("q:", StringComparison.Ordinal) ? key[2..] : null, "std:*", key => "std:" + key, _ => null, Kind: kind);
        var claims = InstanceKeyRegistration.SetClaims([Set("queue", Group, KeyMoveKind.Set), Set("rows", Group, KeyMoveKind.String), Set("other", "elsewhere", KeyMoveKind.Set)], [Group]);

        claims("q:lock").Should().BeTrue("a set of the move's groups maps the key");
        claims("z:lock").Should().BeFalse();
        InstanceKeyRegistration.SetClaims([Set("rows", Group, KeyMoveKind.String), Set("other", "elsewhere", KeyMoveKind.Set)], [Group])("q:lock").Should().BeFalse("neither a data cache nor a set of another group claims it here");

        var registration = InstanceMoveHost.GatesOf(
            Options(null),
            new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, Streams()),
            null!,
            Prefixes,
            (null!, null!),
            new CapabilitySnapshot(null, null!, null!),
            _ => throw new InvalidOperationException("no probe in this row"),
            caches: [Set("queue", Group, KeyMoveKind.Set)]).Registration;

        registration.CacheClaims!("q:lock", RedisType.String).Should().BeTrue("the exemption check asks the set claims too");
    }
    [Fact]
    public void The_registration_the_host_builds_confirms_set_keys_by_the_sets_and_carries_the_applications_maintainer()
    {
        var set = LibraryTests.KeyMove.RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set, InPlacePattern = "queue:*", StandardPattern = "n:queue:*", ParseInPlace = key => key == "queue:ok" ? "ok" : null };
        var application = new MaintainerKeys("ns:s:lock", stream => "ns:h:q" + stream);

        var registration = InstanceMoveHost.GatesOf(
            Options(null),
            new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, Streams()) { ApplicationMaintainer = application },
            null!,
            Prefixes,
            (null!, null!),
            new CapabilitySnapshot(null, null!, null!),
            _ => throw new InvalidOperationException("no probe in this row"),
            [set],
            composer: KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s"))).Registration;

        registration.SetOwned!("queue:ok").Should().BeTrue();
        registration.SetOwned("queue:other").Should().BeFalse("the pattern finds the key, and the set's key map refuses it");
        registration.ApplicationMaintainer.Should().BeSameAs(application);
    }
    [Fact]
    public void The_registration_the_host_builds_reads_the_patterns_of_its_sets_only_under_a_suffix_layout()
    {
        var set = LibraryTests.KeyMove.RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set, InPlacePattern = "queue:*.app.se", StandardPattern = "n:queue:*.app.se" };
        var other = LibraryTests.KeyMove.RegisteredTraitsTests.Cache("rows");
        var suffix = KeyComposer.From(new KeyLayout('.', KeyPlacement.Suffix, "app.s"));
        var prefix = KeyComposer.From(new KeyLayout(':', KeyPlacement.Prefix, "app:s"));

        SuffixRegistration(suffix, set, other).SetPatterns.Should().BeEquivalentTo("queue:*.app.se", "n:queue:*.app.se");
        SuffixRegistration(prefix, set, other).SetPatterns.Should().BeNull("a prefix layout reads its sets as it always did");
        SuffixRegistration(null, set, other).SetPatterns.Should().BeNull();
    }

    // The caches and the AddGroup calls are free to come in another order.
    [Fact]
    public void The_groups_move_in_the_order_of_the_options()
    {
        var options = new InstanceMoveOptions { Groups = ["c", "a", "b"], Source = null!, StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)) };

        var parts = Parts(Options(null) with { Move = options.ToSpec() }, [LibraryTests.KeyMove.RegisteredTraitsTests.Cache("rows") with { Group = "a" }, LibraryTests.KeyMove.RegisteredTraitsTests.Cache("more") with { Group = "c" }]);

        InstanceMoveGates.EarlierGroups(parts.Groups, "c").Should().BeEmpty();
        InstanceMoveGates.EarlierGroups(parts.Groups, "b").Should().Equal("c", "a");
    }

    [Fact]
    public void The_registration_the_host_builds_names_the_final_patterns_the_in_place_patterns_and_the_set_that_cannot_be_read()
    {
        var set = LibraryTests.KeyMove.RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set, InPlacePattern = "queue:*", StandardPattern = "n:queue:*", ParseInPlace = key => key == "queue:boom" ? throw new InvalidOperationException("no") : null };
        var rows = LibraryTests.KeyMove.RegisteredTraitsTests.Cache("rows");

        var registration = SuffixRegistration(null, set, rows);

        registration.InPlaceLeftoverPatterns!.Select(pattern => (pattern.Cache, pattern.Pattern)).Should().Equal(("rows", rows.InPlacePattern));
        registration.FinalScanPatterns.Should().BeEquivalentTo(set.StandardPattern, rows.StandardPattern);
        registration.SetUnreadable!("queue:boom").Should().BeTrue();
        registration.SetUnreadable("queue:ok").Should().BeFalse();
        Parts(Options(null), [rows], routedPatterns: ["routed:*"]).Registration.FinalScanPatterns.Should().BeEquivalentTo(rows.StandardPattern, "routed:*");
    }

    [Theory]
    [InlineData("st:", false)]
    [InlineData("", true)]
    public void The_scan_pattern_a_maintainer_with_a_custom_stream_key_strategy_resolves_is_the_one_checked(string strategyPrefix, bool outside)
    {
        var options = new RedisStreamsTopicOptions { RedisStreamKeyStrategy = new FixedStrategy(strategyPrefix) };

        (RouterServiceCollectionExtensions.StreamPatternOutsideNamespace(options, new CacheOptions { KeyNamespace = "ns" }, string.Empty, Streams()) is not null).Should().Be(outside);
    }

    [Theory]
    [InlineData("a[b]:st:")]
    [InlineData("a*b:st:")]
    [InlineData("a?b:st:")]
    public void A_stream_prefix_with_glob_characters_is_classified_and_checked_as_the_stream_it_names(string prefix)
    {
        var key = prefix + "orders";
        var streams = new InstanceStreams(
            new Dictionary<string, InstanceStreams.Streams>(StringComparer.Ordinal) { [Group] = new([key], [], ["orders"]) },
            prefix);
        var options = Options(TimeSpan.Zero);
        var gates = new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, streams);
        var side = LibraryTests.KeyMove.InstanceInventoryScopeTests.SideOf(RecordSide.Src, "app:");
        var parts = InstanceMoveHost.GatesOf(options, gates, null!, Prefixes, (side, side), new CapabilitySnapshot(null, null!, null!), _ => throw new InvalidOperationException("no probe in this row"));

        parts.Registration.Classify(side, key, RedisType.Stream, out _).Should().Be(InstanceKeyClass.Stream);
        InstanceMoveHost.MaintainerOf(options, streams, Prefixes)(Group).CheckDestination().Should().BeNull();
    }

    [Fact]
    public void The_registration_the_host_builds_takes_the_key_of_a_registered_set_cache_for_claimed_whatever_type_is_stored_there()
    {
        var sets = new[] { LibraryTests.KeyMove.RegisteredTraitsTests.Cache("sets") with { Kind = KeyMoveKind.Set } };

        var parts = Parts(Options(TimeSpan.Zero), sets);

        parts.Registration.CacheClaims!($"{LibraryTests.KeyMove.RegisteredTraitsTests.Library}n:sets:k1", RedisType.String).Should().BeTrue("the set cache is not in the key space, but its name is still its own");
        parts.Registration.CacheClaims!("l:sets:k1", RedisType.List).Should().BeTrue("the in-place name of the set cache is claimed too");
    }

    [Theory]
    [InlineData(true, "src:cache_pattern:l:sets:k1")]
    [InlineData(false, "dst:cache_pattern:l:sets:k1")]
    public void The_start_refuses_an_allowed_key_a_registered_cache_scans_on_either_side(bool source, string reason)
    {
        var sets = new[] { LibraryTests.KeyMove.RegisteredTraitsTests.Cache("sets") with { Kind = KeyMoveKind.Set } };
        var settings = source ? new InstanceMoveGateSettings(AllowedSourceKeys: ["l:sets:k1"]) : new InstanceMoveGateSettings(AllowedDestinationKeys: ["l:sets:k1"]);

        InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), sets, settings)).Should().Be(new GateFailure(KeyMoveGateIds.StartAllowedKey, reason));
        InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), sets)).Should().BeNull("nothing is allowed by default");
    }

    [Fact]
    public void The_start_refuses_an_allowed_key_a_routed_cache_outside_the_move_sweeps_with_its_other_versions()
    {
        var format = new SegmentVersionFormat("l:", ":");
        var routed = new Dictionary<string, RoutedEntry>(StringComparer.Ordinal)
        {
            ["items"] = new RoutedEntry("other", key => "pre:l:v2:" + key, "v2", "v1", format),
            ["plain"] = new RoutedEntry("other", key => key, null),
        };
        var patterns = KeyMoveBuilder.RoutedPatternsOf(routed);
        var settings = new InstanceMoveGateSettings(AllowedSourceKeys: ["pre:l:v1:k"]);

        patterns.Should().Equal("pre:l:*:*");
        InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), settings: settings, routedPatterns: patterns)).Should().Be(new GateFailure(KeyMoveGateIds.StartAllowedKey, "src:cache_pattern:pre:l:v1:k"));
        InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), settings: settings)).Should().BeNull("a cache the move does not register is not known without its patterns");
    }

    [Theory]
    [InlineData("pre:", "src:prefix_cache_pattern:pre:")]
    [InlineData("pre:l:v1:", "src:prefix_cache_pattern:pre:l:v1:")]
    [InlineData("pre:x:", null)]
    public void A_key_prefix_that_meets_a_cache_scan_pattern_refuses_the_start(string prefix, string? reason)
    {
        var patterns = new[] { "pre:l:*:*" };
        var settings = new InstanceMoveGateSettings { AllowedKeyPrefixes = [prefix] };

        InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), settings: settings, routedPatterns: patterns))
            .Should().Be(reason is null ? null : new GateFailure(KeyMoveGateIds.StartAllowedKey, reason));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_malformed_reserved_name_in_an_allow_list_is_a_start_failure_and_not_an_exception(bool source)
    {
        var parts = Parts(Options(TimeSpan.Zero), settings: new InstanceMoveGateSettings());
        var key = parts.Source.LibraryPrefix + "mg:{not a group}:state:write-deadline:" + new string('a', 32);
        var settings = source ? new InstanceMoveGateSettings(AllowedSourceKeys: [key]) : new InstanceMoveGateSettings(AllowedDestinationKeys: [key]);

        var refusal = InstanceGateInputs.AllowedKeyRefusalOf(Parts(Options(TimeSpan.Zero), settings: settings));

        refusal.Should().Be(new GateFailure(KeyMoveGateIds.StartAllowedKey, $"{(source ? "src" : "dst")}:malformed_library_name:{key}"));
    }

    [Fact]
    public void The_dry_run_leaves_nothing_out_of_its_estimate_for_an_allow_list_the_start_would_refuse()
    {
        var sets = new[] { LibraryTests.KeyMove.RegisteredTraitsTests.Cache("sets") with { Kind = KeyMoveKind.Set } };
        var refused = Parts(Options(TimeSpan.Zero), sets, new InstanceMoveGateSettings(AllowedSourceKeys: ["l:sets:k1", "unowned"]));
        var valid = Parts(Options(TimeSpan.Zero), sets, new InstanceMoveGateSettings(AllowedSourceKeys: ["unowned"]));

        InstanceGateInputs.AllowedKeysForDryRun(refused).Should().BeNull("one refused key makes the whole list unvalidated");
        InstanceGateInputs.AllowedKeysForDryRun(valid)!.Holds(RecordSide.Src, valid.Source.ToPhysical("unowned")).Should().BeTrue();
    }

    // A layout that leads with the affix leaves a set key outside the owned prefix, where it is read as foreign.
    [Theory]
    [InlineData(true, "finished", null)]
    [InlineData(false, "finished", null)]
    [InlineData(true, "own", "standard_keys:1")]
    [InlineData(false, "own", "standard_keys:1")]
    [InlineData(true, "two_sets", "standard_keys:1")]
    [InlineData(false, "two_sets", "standard_keys:1")]
    [InlineData(true, "set_and_hash", "standard_keys:1")]
    [InlineData(true, "map_throws", "unowned_standard_keys")]
    [InlineData(false, "map_throws", "standard_keys:1")]
    [InlineData(false, "standard_name", "standard_keys:1")]
    [InlineData(false, "own_map_throws", "standard_keys:1")]
    [InlineData(false, "drain_asks_a_sibling_in_place", "standard_keys:1")]
    [InlineData(false, "drain_asks_a_sibling_standard", "standard_keys:1")]
    [InlineData(false, "no_set", "standard_keys:1")]
    [InlineData(false, "string_at_the_name", "standard_keys:1")]
    public async Task Only_a_set_that_one_set_cache_of_another_registered_group_claims_is_left_out_of_the_empty_check(bool suffix, string condition, string? reason)
    {
        const string finished = "g2";
        const string end = ".app.s";
        var tail = suffix ? end : string.Empty;
        KeyMoveCache Of(string name, string group, KeyMoveKind kind = KeyMoveKind.Set) => new(
            name, group, false, false, false, null, "q:*" + tail, k => "q:" + k + tail, k => k.StartsWith("q:", StringComparison.Ordinal) ? k[2..] : null, "n:q:*" + tail, k => "n:q:" + k + tail, k => k.StartsWith("n:q:", StringComparison.Ordinal) ? k[4..] : null, Kind: kind);
        KeyMoveCache[] caches = condition switch
        {
            "own" => [Of("queue", Group)],
            "two_sets" => [Of("queue", finished), Of("more", Group)],
            "set_and_hash" => [Of("queue", finished), Of("rows", Group, KeyMoveKind.Hash) with { StandardPattern = "q:*" + tail, ParseStandard = k => k.StartsWith("q:", StringComparison.Ordinal) ? k[2..] : null }],
            "map_throws" => [Of("queue", finished), Of("more", Group) with { OwnsStandard = _ => throw new FormatException(), OwnsInPlace = _ => throw new FormatException() }],
            "no_set" => [],
            "own_map_throws" => [Of("queue", finished) with { ParseInPlace = _ => throw new FormatException() }],
            // The drain of a group scans the patterns of all its sets and asks each set about each key it finds.
            "drain_asks_a_sibling_in_place" => [Of("queue", finished), Of("near", Group) with { ParseInPlace = _ => null }, Of("far", Group) with { InPlacePattern = "z:*" }],
            "drain_asks_a_sibling_standard" =>
            [
                Of("queue", finished),
                Of("near", Group) with { InPlacePattern = "z:*", StandardPattern = "q:*", ParseStandard = _ => null },
                Of("far", Group) with { InPlacePattern = "z:*", StandardPattern = "y:*", ParseStandard = k => k.StartsWith("q:", StringComparison.Ordinal) ? k[2..] : null },
            ],
            _ => [Of("queue", finished)],
        };
        var composer = KeyComposer.From(suffix ? new KeyLayout('.', KeyPlacement.Suffix, "app.s") : new KeyLayout(':', KeyPlacement.Prefix, "lib:s"));
        var registration = InstanceMoveHost.GatesOf(
            Options(null) with { Move = new InstanceMoveSpec([Group, finished], null!, new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0))) },
            new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, Streams()),
            new RegisteredKeySpace([.. caches.Where(cache => cache.Kind != KeyMoveKind.Set)], "lib:", composer: composer),
            Prefixes,
            (null!, null!),
            new CapabilitySnapshot(null, null!, null!),
            _ => throw new InvalidOperationException("no probe in this row"),
            caches,
            composer: composer).Registration;
        var primary = new LibraryTests.KeyMove.ScriptedPrimary(new IPEndPoint(IPAddress.Loopback, 6379));
        primary.Databases[0] = new() { [(condition == "standard_name" ? "n:q:1" : "q:1") + tail] = condition == "string_at_the_name" ? "string" : "set" };

        var inventory = await LibraryTests.KeyMove.InstanceInventoryScopeTests.ReadAsync(primary, RecordSide.Dst, connectorPrefix: string.Empty, registration: registration, composer: composer, affixes: suffix ? [end] : null);

        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: [finished])?.Reason.Should().Be(reason);
        (InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false, otherGroups: [finished]) is null).Should().Be(reason is null);
        InstanceMoveGates.DestinationNotEmpty(inventory, Group, allowStreams: false).Should().NotBeNull("one group alone counts every set");
    }

    private static InstanceKeyRegistration SuffixRegistration(KeyComposer? composer, params KeyMoveCache[] caches) => InstanceMoveHost.GatesOf(
        Options(null),
        new InstanceHostGates(null!, "nodes", new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, Streams()),
        null!,
        Prefixes,
        (null!, null!),
        new CapabilitySnapshot(null, null!, null!),
        _ => throw new InvalidOperationException("no probe in this row"),
        caches,
        composer: composer).Registration;

    private static InstanceGateParts Parts(InstanceHostOptions options, IReadOnlyList<KeyMoveCache>? caches = null, InstanceMoveGateSettings? settings = null, IReadOnlyList<string>? routedPatterns = null) => InstanceMoveHost.GatesOf(
        options,
        new InstanceHostGates(null!, "nodes", settings ?? new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 3), true, Streams()),
        new RegisteredKeySpace([.. (caches ?? []).Where(cache => cache.Kind != KeyMoveKind.Set)], "l:", null, [], new Dictionary<string, TimeSpan>()),
        Prefixes,
        (LibraryTests.KeyMove.InstanceInventoryScopeTests.SideOf(RecordSide.Src, "app:"), LibraryTests.KeyMove.InstanceInventoryScopeTests.SideOf(RecordSide.Dst, "app:")),
        new CapabilitySnapshot(null, null!, null!),
        _ => throw new InvalidOperationException("no probe in this row"),
        caches,
        routedPatterns);

    private static InstanceStreams Streams() => new(
        new Dictionary<string, InstanceStreams.Streams>(StringComparer.Ordinal) { [Group] = new(["st:a", "st:b"], ["st:a@", "st:b@"], ["a", "b"]) },
        "st:");

    private static InstanceHostOptions Options(TimeSpan? bound) => new(
        new InstanceMoveSpec([Group], null!, new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0))) { ClockRegressionBound = bound },
        null!,
        RedisReadFrom.Master,
        "app",
        new UnknownTopics(),
        new UnknownTopics(),
        NullLogger.Instance);

    private sealed class FixedStrategy(string prefix) : UiPath.Caching.Broadcast.Redis.IRedisStreamKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public RedisKey GetRedisKey(TopicKey topicKey) => prefix + topicKey.Name;
    }
}
