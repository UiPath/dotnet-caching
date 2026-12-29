using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

// UseKeyMove: what a build accepts, each rule that refuses, and the traits and key map the setup carries.
public class KeyMoveRegistrationTests
{
    private const string MoverStart = "Router:KeyMove:Mover:StartKeysPerSecond";

    private static readonly string[] ExpectedCacheIds = ["a", "b"];

    [Fact]
    public static void Key_move_evidence_settings_use_the_router_configuration_and_advert_lifetime()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:KeyMove:NodeListStableWindow"] = "00:00:25",
            ["Router:KeyMove:MemoryCapacityBytes"] = "2000000",
        }).Build();
        var lifetime = TimeSpan.FromSeconds(7);

        var defaults = RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), config.GetSection("Other"), lifetime);
        var configured = RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), config.GetSection("Router"), lifetime);

        defaults.AdvertFresh.Should().Be(lifetime);
        defaults.RequiredNodeListStability.Should().Be(lifetime * 2);
        defaults.MemoryCapacityBytes.Should().BeNull();
        configured.AdvertFresh.Should().Be(lifetime);
        configured.RequiredNodeListStability.Should().Be(TimeSpan.FromSeconds(25));
        configured.MemoryCapacityBytes.Should().Be(2_000_000);
    }

    [Theory]
    [InlineData(null, null, null, null, null)]
    [InlineData(null, null, "300", null, 300L)]
    [InlineData(null, "200", "300", null, 200L)]
    [InlineData("100", null, "300", 100L, 300L)]
    [InlineData("100", " 200 ", null, 100L, 200L)]
    [InlineData("100", null, null, 100L, null)]
    public static void Each_side_of_an_instance_move_has_its_own_memory_capacity_and_only_the_destination_takes_the_shared_one(
        string? source, string? destination, string? shared, long? expectedSource, long? expectedDestination)
    {
        var router = CapacitySettings(source, destination, shared);

        var driver = RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), router, null, instanceMove: true);

        driver.MemoryCapacityOf(RecordSide.Src).Should().Be(expectedSource);
        driver.MemoryCapacityOf(RecordSide.Dst).Should().Be(expectedDestination);
        driver.MemoryCapacityBytes.Should().Be(shared is null ? null : 300L, "a group that moves its keys in place reads the shared setting");
    }

    [Fact]
    public static void A_key_move_reads_no_instance_move_capacity()
    {
        var driver = RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), CapacitySettings("100", "200", "300"), null);

        driver.MemoryCapacityBytes.Should().Be(300);
        driver.SourceMemoryCapacityBytes.Should().BeNull();
        driver.DestinationMemoryCapacityBytes.Should().BeNull();
    }

    [Theory]
    [InlineData("MemoryCapacityBytes", "0")]
    [InlineData("NodeListStableWindow", "-00:00:01")]
    public static void A_nonpositive_key_move_evidence_setting_is_rejected(string name, string value)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { [$"Router:KeyMove:{name}"] = value }).Build();

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), config.GetSection("Router"), null);

        read.Should().Throw<InvalidOperationException>().WithMessage($"*{name} must be positive*");
    }

    [Fact]
    public static void A_step_interval_not_below_the_inventory_reuse_window_is_rejected_naming_both()
    {
        var router = new ConfigurationBuilder().Build().GetSection("Router");
        var reuse = StageDriverOptions.InventoryReuse;
        var largest = reuse - TimeSpan.FromTicks(1);

        var read = () => RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions { StepInterval = reuse }, router, null);

        read.Should().Throw<InvalidOperationException>().WithMessage($"*StepInterval ({reuse}) must be below the inventory reuse window ({reuse})*");
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions { StepInterval = largest }, router, null).StepInterval.Should().Be(largest);
    }

    [Fact]
    public static void An_instance_move_needs_an_advert_lifetime_of_two_step_intervals_and_one_advertise_interval_and_the_message_names_both_settings_and_the_minimum()
    {
        var router = new ConfigurationBuilder().Build().GetSection("Router");
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromSeconds(2) };
        var interval = TimeSpan.FromSeconds(1);
        var minimum = TimeSpan.FromSeconds(5);

        var tooShort = () => RouterServiceCollectionExtensions.ReadKeyMoveDriver(driver, router, minimum - TimeSpan.FromTicks(1), instanceMove: true, advertiseInterval: interval);

        tooShort.Should().Throw<InvalidOperationException>().WithMessage($"*LivenessWindow ({minimum - TimeSpan.FromTicks(1)}) is too short for an instance move*every {driver.StepInterval}*AdvertiseInterval ({interval}), which is {minimum}. Raise Redis:FormatNegotiation:LivenessWindow or lower Redis:FormatNegotiation:AdvertiseInterval.");
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(driver, router, minimum, instanceMove: true, advertiseInterval: interval).AdvertFresh.Should().Be(minimum);
    }

    [Fact]
    public static void The_defaults_of_an_instance_move_and_any_lifetime_of_a_move_that_has_no_instance_groups_are_accepted()
    {
        var router = new ConfigurationBuilder().Build().GetSection("Router");
        var negotiation = new FormatNegotiationOptions();

        RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), router, negotiation.LivenessWindow, instanceMove: true, advertiseInterval: negotiation.AdvertiseInterval).AdvertFresh.Should().Be(negotiation.LivenessWindow);
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), router, null, instanceMove: true).AdvertFresh.Should().Be(new StageDriverOptions().AdvertFresh);
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), router, TimeSpan.FromMilliseconds(1)).AdvertFresh.Should().Be(TimeSpan.FromMilliseconds(1), "only an instance move compares node lists pass by pass");
    }

    [Fact]
    public static void A_valid_registration_builds_a_setup_with_the_traits_the_driver_reads()
    {
        var setup = Builder(Routed("a", "g1"), Routed("b", "g1")).UseKeyMove(new Stage(), p => p
            .UseLibraryKeyPrefix("lib:")
            .AddGroup("g1", listed: true)
            .AddCache(Cache("a", noOrigin: true, ttl: TimeSpan.FromHours(1)))
            .AddCache(Cache("b", refill: true, ttl: TimeSpan.FromHours(3)))).BuildKeyMove()!;

        setup.LibraryPrefix.Should().Be("lib:");
        setup.Groups.Should().ContainSingle().Which.Should().Match<GroupRegistration>(g => g.Name == "g1" && g.Flagged && g.Listed && g.CacheIds != null && g.CacheIds.SequenceEqual(ExpectedCacheIds));
        setup.Facts.HasNoOrigin("g1", ["a", "b"]).Should().BeTrue("a NoOrigin cache takes the S2 barrier");
        setup.Facts.HasNoOrigin("g1", ["b"]).Should().BeFalse();
        setup.Facts.AllAcceptRefill("g1", ["b"]).Should().BeTrue();
        setup.Facts.AllAcceptRefill("g1", ["a", "b"]).Should().BeFalse();
        setup.Facts.LongestSourceTtl("g1").Should().Be(TimeSpan.FromHours(3));
        setup.Facts.ClaimWired("g1").Should().BeTrue();
    }

    [Fact]
    public static void Router_key_move_timings_preserve_defaults_and_apply_configured_overrides()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyMove:AckStableWindow"] = "00:00:01",
            ["Router:KeyMove:AckStableWindow"] = "00:00:07",
            ["Router:KeyMove:CloseDelay"] = "05:00:00",
            ["Router:KeyMove:CloseConfirm"] = "00:00:09",
            ["Router:KeyMove:MoverPassInterval"] = "00:00:11",
            ["Router:KeyMove:MoverPollInterval"] = "00:00:03",
            ["Router:KeyMove:PromotionTimeout"] = "00:00:08",
        }).Build();
        var registered = Valid().BuildKeyMove()!;
        var defaults = RouterServiceCollectionExtensions.ReadKeyMoveOptions(config.GetSection("Other"));
        var defaultDriver = defaults.ApplyTo(registered.Driver);
        var defaultMover = defaults.ApplyTo(new MoverOptions());
        defaultDriver.AckStableWindow.Should().Be(TimeSpan.FromMinutes(2));
        defaultDriver.CloseDelay.Should().BeNull("the close gate uses the group's source TTL, capped at seven days");
        defaultDriver.CopiedSoak.Should().Be(TimeSpan.FromDays(7));
        defaultDriver.CloseConfirm.Should().Be(TimeSpan.FromMinutes(2));
        defaultMover.MoverPassInterval.Should().Be(TimeSpan.FromSeconds(30));
        defaultMover.MoverPollInterval.Should().Be(TimeSpan.FromSeconds(2));
        defaults.PromotionTimeout.Should().Be(TimeSpan.FromSeconds(20));

        var timings = RouterServiceCollectionExtensions.ReadKeyMoveOptions(config.GetSection("Router"));
        var driver = timings.ApplyTo(registered.Driver);
        var mover = timings.ApplyTo(new MoverOptions { ScanCount = 42 });

        driver.AckStableWindow.Should().Be(TimeSpan.FromSeconds(7));
        driver.CloseDelay.Should().Be(TimeSpan.FromHours(5));
        driver.CloseConfirm.Should().Be(TimeSpan.FromSeconds(9));
        driver.StepInterval.Should().Be(TimeSpan.FromSeconds(2));
        mover.MoverPassInterval.Should().Be(TimeSpan.FromSeconds(11));
        mover.MoverPollInterval.Should().Be(TimeSpan.FromSeconds(3));
        mover.ScanCount.Should().Be(42);
        timings.PromotionTimeout.Should().Be(TimeSpan.FromSeconds(8));
    }

    [Fact]
    public static void MoveMinTtl_is_ten_minutes_unless_the_group_says_otherwise_and_a_cache_overrides_the_group()
    {
        var setup = Builder(Routed("a", "g1"), Routed("b", "g1"), Routed("c", "g2")).UseKeyMove(new Stage(), p => p
            .UseLibraryKeyPrefix("lib:")
            .AddGroup("g1")
            .AddGroup("g2")
            .UseMoveMinTtl("g1", TimeSpan.FromMinutes(3))
            .AddCache(Cache("a"))
            .AddCache(Cache("b", moveMinTtl: TimeSpan.Zero))
            .AddCache(Cache("c", group: "g2"))).BuildKeyMove()!;

        setup.KeySpace.MoveMinTtl("g1", "a").Should().Be(TimeSpan.FromMinutes(3));
        setup.KeySpace.MoveMinTtl("g1", "b").Should().Be(TimeSpan.Zero);
        setup.KeySpace.MoveMinTtl("g2", "c").Should().Be(TimeSpan.FromMinutes(10));
    }

    [Fact]
    public static void A_negative_MoveMinTtl_or_one_for_a_group_that_was_not_added_is_refused()
    {
        var negative = () => new KeyMoveBuilder().UseMoveMinTtl("g1", TimeSpan.FromSeconds(-1));
        negative.Should().Throw<ArgumentOutOfRangeException>();
        var negativeCache = () => Builder(Routed("a", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", moveMinTtl: TimeSpan.FromSeconds(-1)))).BuildKeyMove();
        negativeCache.Should().Throw<InvalidOperationException>().WithMessage("*MoveMinTtl*");
        var unknown = () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).UseMoveMinTtl("g9", TimeSpan.Zero)).BuildKeyMove();
        unknown.Should().Throw<InvalidOperationException>().WithMessage("*g9*");
    }

    [Fact]
    public static void The_key_map_uses_the_router_registration_for_the_in_place_side_and_the_registered_one_for_the_standard_side()
    {
        var setup = Valid().BuildKeyMove()!;

        setup.KeySpace.Patterns("g1", MoveSide.InPlace).Should().Equal("l:a:*");
        setup.KeySpace.Patterns("g1", MoveSide.Standard).Should().Equal("lib:n:a:*");
        setup.KeySpace.OwnersOf("g1", MoveSide.InPlace, "l:a:k").Should().Equal("a");
        setup.KeySpace.IsMovable("g1", MoveSide.InPlace, "a", "l:a:k", null).Should().BeTrue("the router's own key format round-trips");
        setup.KeySpace.IsMovable("g1", MoveSide.Standard, "a", "lib:n:a:k", null).Should().BeTrue();
        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, "l:a:k").Should().BeEmpty();
    }

    [Fact]
    public static void Without_UseKeyMove_nothing_is_built() => Builder(Routed("a", "g1")).BuildKeyMove().Should().BeNull();

    [Theory]
    [MemberData(nameof(Refusals))]
    public static void Each_rule_refuses_at_build(string rule)
    {
        var (_, make, message) = RefusalCases().Single(item => item.Rule == rule);
        var act = () => make().BuildKeyMove();

        act.Should().Throw<Exception>(rule).WithMessage($"*{message}*");
    }

    public static TheoryData<string> Refusals()
    {
        var data = new TheoryData<string>();
        foreach (var (rule, _, _) in RefusalCases())
        {
            data.Add(rule);
        }

        return data;
    }

    [Fact]
    public static void Caches_that_share_a_pattern_are_accepted_when_each_has_a_predicate()
    {
        var setup = Builder(Routed("a", "g1"), Routed("b", "g1")).UseKeyMove(new Stage(), p => p
            .UseLibraryKeyPrefix("lib:")
            .AddGroup("g1")
            .AddCache(Cache("a", standardPattern: "lib:n:*", owns: k => k.StartsWith("lib:n:a", StringComparison.Ordinal)))
            .AddCache(Cache("b", standardPattern: "lib:n:*", owns: k => k.StartsWith("lib:n:b", StringComparison.Ordinal)))).BuildKeyMove()!;

        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, "lib:n:b:entry").Should().Equal("b");
        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, "lib:n:b1").Should().BeEmpty();
    }

    [Fact]
    public static void The_arguments_are_checked_when_they_are_given()
    {
        var builder = new RouterBuilder();

        ((Action)(() => builder.UseKeyMove(null!, _ => { }))).Should().Throw<ArgumentNullException>();
        ((Action)(() => builder.UseKeyMove(new Stage(), null!))).Should().Throw<ArgumentNullException>();
        ((Action)(() => new KeyMoveBuilder().AddGroup(" "))).Should().Throw<ArgumentException>();
        ((Action)(() => new KeyMoveBuilder().AddCache(null!))).Should().Throw<ArgumentNullException>();
        ((Action)(() => new KeyMoveBuilder().UseLibraryKeyPrefix(string.Empty))).Should().Throw<ArgumentException>();
    }

    [Fact]
    public static void The_mover_rates_bind_from_the_router_KeyMove_Mover_section_and_follow_a_reload()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            [MoverStart] = "5",
            ["Router:KeyMove:Mover:MaxKeysPerSecond"] = "50",
            ["Router:KeyMove:Mover:CpuRedPercent"] = "80",
            ["Router:KeyMove:Mover:Windows:0:Start"] = "01:00:00",
            ["Router:KeyMove:Mover:Windows:0:End"] = "05:00:00",
        }).Build();
        using var provider = MoverHost(config).BuildServiceProvider();
        var rates = provider.GetRequiredService<IOptionsMonitor<KeyMoveMoverOptions>>();

        rates.CurrentValue.StartKeysPerSecond.Should().Be(5);
        rates.CurrentValue.MaxKeysPerSecond.Should().Be(50);
        rates.CurrentValue.CpuRedPercent.Should().Be(80);
        rates.CurrentValue.Windows.Should().ContainSingle().Which.End.Should().Be(TimeSpan.FromHours(5));
        config[MoverStart] = "7";
        config.Reload();

        rates.CurrentValue.StartKeysPerSecond.Should().Be(7, "the mover reads its rates on each evaluation");
    }

    [Fact]
    public static async Task A_mover_rate_under_the_floor_fails_the_start_and_a_reload_to_it_keeps_the_last_valid_rates()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { [MoverStart] = "0.05" }).Build();
        using (var refused = new HostBuilder().ConfigureServices(services => MoverHost(config, services)).Build())
        {
            var start = () => refused.StartAsync(TestContext.Current.CancellationToken);
            await start.Should().ThrowAsync<OptionsValidationException>().WithMessage("*StartKeysPerSecond*");
        }

        config[MoverStart] = "5";
        using var provider = MoverHost(config).BuildServiceProvider();
        var rates = LastGoodOptions.Over(provider.GetRequiredService<IOptionsMonitor<KeyMoveMoverOptions>>());
        rates.CurrentValue.StartKeysPerSecond.Should().Be(5);
        config[MoverStart] = "0.05";

        // The options monitor validates as the section reloads, and throws to whoever raised the reload.
        _ = Record.Exception(config.Reload);

        rates.CurrentValue.StartKeysPerSecond.Should().Be(5);
        config[MoverStart] = "fast";
        _ = Record.Exception(config.Reload);

        rates.CurrentValue.StartKeysPerSecond.Should().Be(5, "a value the binder cannot read is refused like one the validator refuses");
    }

    [Fact]
    public static void An_invalid_registration_fails_the_host_build_and_no_registration_changes_nothing()
    {
        var services = new ServiceCollection().AddLogging();
        var configuration = new ConfigurationBuilder().Build();

        var act = () => services.AddCachingRouter(
            configuration,
            router => router
                .UseLibraryWhen(_ => true)
                .UseEnvelope(new Support.InPlaceEnvelopeProxy())
                .Add(Router("a", "g1"))
                .UseKeyMove(new Stage(), p => p.AddGroup("g1").AddCache(Cache("a"))));

        act.Should().Throw<InvalidOperationException>().WithMessage("*UseLibraryKeyPrefix*");
    }

    [Fact]
    public static void AtMostOnce_implies_NoOrigin_so_the_group_takes_the_S2_switching()
    {
        var setup = Builder(Routed("a", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", atMostOnce: true))).BuildKeyMove()!;

        setup.Facts.HasNoOrigin("g1", ["a"]).Should().BeTrue();
    }

    [Fact]
    public static void An_excluded_keyspace_that_cannot_overlap_a_moving_pattern_is_accepted_and_reaches_the_key_space()
    {
        var setup = Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).ExcludeKeyspace("lib:s:*").ExcludeKeyspace("lib:h:*")).BuildKeyMove()!;

        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, "lib:n:a:k").Should().Equal("a");
        setup.KeySpace.OwnersOf("g1", MoveSide.Standard, "lib:s:a:k").Should().BeEmpty();
    }

    [Fact]
    public static void An_excluded_pattern_is_required_to_say_something() => ((Action)(() => new KeyMoveBuilder().ExcludeKeyspace(" "))).Should().Throw<ArgumentException>();

    [Fact]
    public static void A_format_function_that_throws_on_a_probe_key_is_judged_at_use_time_not_refused()
    {
        var setup = Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", formatStandard: key => "lib:n:a:" + long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)))).BuildKeyMove();

        setup.Should().NotBeNull();
    }

    [Fact]
    public static void A_function_that_returns_a_key_outside_the_namespace_on_a_probe_it_takes_is_still_refused()
    {
        var act = () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", formatStandard: key => key == "k" ? "other:" + key : "lib:n:a:" + key))).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage("*outside the application's namespace*");
    }

    [Fact]
    public static void A_throwing_alert_handler_is_swallowed_and_the_others_still_get_their_alerts()
    {
        var seen = 0;
        var setup = Builder(Routed("a", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).OnAlert(_ =>
        {
            seen++;
            throw new InvalidOperationException("handler failed");
        })).BuildKeyMove()!;

        var act = () => setup.Alert!(new KeyMoveAlert("g1", "code", "detail"));

        act.Should().NotThrow();
        seen.Should().Be(1);
    }

    private static IConfigurationSection CapacitySettings(string? source, string? destination, string? shared) =>
        new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Source:MemoryCapacityBytes"] = source,
            ["Router:InstanceMove:Destination:MemoryCapacityBytes"] = destination,
            ["Router:KeyMove:MemoryCapacityBytes"] = shared,
        }).Build().GetSection("Router");

    private static KeyMoveCacheRegistration NullParse() => new()
    {
        Name = "a",
        Group = "g1",
        InPlacePattern = "l:a:*",
        ParseInPlaceKey = null!,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "a"),
    };

    private static (string Rule, Func<RouterBuilder> Make, string Message)[] RefusalCases() =>
    [
        ("no prefix", () => Using(p => p.AddGroup("g1").AddCache(Cache("a"))), "UseLibraryKeyPrefix"),
        ("prefix with a brace", () => Using(p => p.UseLibraryKeyPrefix("a{b:").AddGroup("g1").AddCache(Cache("a"))), "brace"),
        ("prefix with a glob character", () => Using(p => p.UseLibraryKeyPrefix("app[1]:").AddGroup("g1").AddCache(Cache("a"))), "glob character"),
        ("prefix with a star", () => Using(p => p.UseLibraryKeyPrefix("app*:").AddGroup("g1").AddCache(Cache("a"))), "glob character"),
        ("no group", () => Using(p => p.UseLibraryKeyPrefix("lib:")), "no group"),
        ("group name with a forbidden character", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g+1").AddCache(Cache("a", group: "g+1"))), "cannot take part"),
        ("group added twice", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddGroup("g1").AddCache(Cache("a"))), "added twice"),
        ("cache name with a forbidden character", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a=b"))), "cannot take part"),
        ("cache in two groups", () => Builder(Routed("a", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddGroup("g2").AddCache(Cache("a")).AddCache(Cache("a", group: "g2"))), "added twice"),
        ("cache added twice with other patterns", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).AddCache(Cache("a", standardPattern: "lib:n:other:*", owns: _ => true))), "added twice"),
        ("standard pattern outside the namespace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", standardPattern: "n:*"))), "outside the application's namespace"),
        ("formatted standard key outside the namespace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", formatStandard: key => "n:" + key))), "outside the application's namespace"),
        ("standard pattern that can overlap an excluded keyspace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).ExcludeKeyspace("lib:n:*")), "can overlap the excluded keyspace"),
        ("standard pattern under a wider excluded keyspace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).ExcludeKeyspace("lib:*")), "can overlap the excluded keyspace"),
        ("in-place pattern in the move claim keyspace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", inPlacePattern: "lib:mx:*"))), "claim keyspace"),
        ("in-place pattern that can overlap an excluded keyspace", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")).ExcludeKeyspace("l:a:k*")), "in-place pattern"),
        ("in-place pattern that is a bare wildcard", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", inPlacePattern: "*"))), "starts with a wildcard"),
        ("router cache of the group left out of AddCache", () => Builder(Routed("a", "g1"), Routed("forgotten", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a"))), "not registered with AddCache"),
        ("pattern shared across groups without predicates", () => Builder(Routed("a", "g1"), Routed("b", "g2")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddGroup("g2").AddCache(Cache("a", standardPattern: "lib:n:*")).AddCache(Cache("b", group: "g2", standardPattern: "lib:n:*"))), "ownership predicate"),
        ("second UseKeyMove", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a"))).UseKeyMove(new Stage(), _ => { }), "already called"),
        ("null cache name", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache(null!))), "cannot take part"),
        ("null parse delegate", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(NullParse())), "needs ParseInPlaceKey"),
        ("cache group not added", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", group: "other"))), "was not added"),
        ("cache not routed", () => Builder().UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a"))), "not registered with the router"),
        ("cache routed in another group", () => Builder(Routed("a", "g2")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a"))), "not registered with the router in the group 'g1'"),
        ("group without a cache", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddGroup("empty").AddCache(Cache("a"))), "has no cache"),
        ("empty scan pattern", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", standardPattern: " "))), "scan pattern"),
        ("source life not positive", () => Using(p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", ttl: TimeSpan.Zero))), "MaxSourceTtl"),
        ("caches that share a pattern without predicates", () => Builder(Routed("a", "g1"), Routed("b", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a", standardPattern: "lib:n:*")).AddCache(Cache("b", standardPattern: "lib:n:*"))), "ownership predicate"),
        ("caches with versions that share a standard pattern without predicates", () => Builder(Routed("a", "g1"), Routed("b", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Versioned("a", "2")).AddCache(Versioned("b", "3"))), "ownership predicate"),
    ];

    private static IServiceCollection MoverHost(IConfiguration configuration, IServiceCollection? services = null) =>
        (services ?? new ServiceCollection()).AddLogging().AddCachingRouter(
            configuration,
            router => router
                .UseLibraryWhen(_ => true)
                .UseEnvelope(new Support.InPlaceEnvelopeProxy())
                .Add(Router("a", "g1"))
                .UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a"))),
            "Router");

    private static RouterBuilder Valid() => Builder(Routed("a", "g1")).UseKeyMove(new Stage(), p => p.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddCache(Cache("a")));

    private static RouterBuilder Using(Action<KeyMoveBuilder> configure) => Builder(Routed("a", "g1")).UseKeyMove(new Stage(), configure);

    private static RouterBuilder Builder(params RouterCacheRegistration<string>[] routed)
    {
        var builder = new RouterBuilder();
        foreach (var registration in routed)
        {
            builder.Add(registration);
        }

        return builder;
    }

    private static RouterCacheRegistration<string> Routed(string name, string group) => Router(name, group);

    private static RouterCacheRegistration<string> Router(string name, string group) =>
        new() { Name = name, Group = group, Source = new Source(), RedisKey = key => $"l:{name}:{key}" };

    private static KeyMoveCacheRegistration Cache(string name, string group = "g1", bool noOrigin = false, bool refill = false, TimeSpan? ttl = null, string? inPlacePattern = null, string? standardPattern = null, Func<string, bool>? owns = null, bool atMostOnce = false, Func<string, string>? formatStandard = null, TimeSpan? moveMinTtl = null) => new()
    {
        Name = name,
        Group = group,
        NoOrigin = noOrigin,
        AcceptRefill = refill,
        MaxSourceTtl = ttl,
        InPlacePattern = inPlacePattern ?? $"l:{name}:*",
        ParseInPlaceKey = key => key.StartsWith($"l:{name}:", StringComparison.Ordinal) ? key[(3 + name.Length)..] : null,
        AtMostOnce = atMostOnce,
        StandardKeyFormat = new DelegateStandardKeyFormat(standardPattern ?? $"lib:n:{name}:*", formatStandard ?? (key => $"lib:n:{name}:{key}"), key => key.StartsWith($"lib:n:{name}:", StringComparison.Ordinal) ? key[$"lib:n:{name}:".Length..] : null),
        OwnsStandardKey = owns,
        MoveMinTtl = moveMinTtl,
    };

    private static KeyMoveCacheRegistration Versioned(string name, string version) => new()
    {
        Name = name, Group = "g1", Version = () => version, InPlaceKeysHaveNoVersion = true, InPlacePattern = $"l:{name}:*",
        ParseInPlaceKey = _ => null,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib", "n", "version"),
    };

    private sealed class Stage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    private sealed class Source : ISourceCache<string>
    {
        public ValueTask<SourceRead<string>> GetAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> SetAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<AddResult> TryAddAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
