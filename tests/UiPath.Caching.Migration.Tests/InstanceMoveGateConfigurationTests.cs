using Microsoft.Extensions.Configuration;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

public sealed class InstanceMoveGateConfigurationTests
{
    [Fact]
    public void The_foreign_source_key_settings_default_to_an_empty_listing_and_a_64_mib_budget()
    {
        var input = InstanceMoveGateConfiguration.Bind(Input(), Configuration().GetSection("Router"));

        input.Settings.AllowedForeignSourceKeyCount.Should().Be(0);
        input.Settings.AllowedForeignSourceKeyListingSha256.Should().BeNull();
        input.Settings.ForeignSourceKeyListingMaxBytes.Should().Be(67_108_864);
        input.Settings.CapacityGrowthFactor.Should().Be(1.25m);
        input.Settings.CapacityReserveBytes.Should().Be(67_108_864);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData("false", false)]
    [InlineData("true", true)]
    public void The_router_section_binds_the_destination_pubsub_opt_in(string? value, bool optIn)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Router:InstanceMove:DestinationPubSub"] = value }).Build();

        var input = InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        input.Broadcast.DestinationPubSubOptIn.Should().Be(optIn);
    }

    [Fact]
    public void An_opt_in_the_input_already_carries_is_kept()
    {
        var initial = Input();
        var input = InstanceMoveGateConfiguration.Bind(initial with { Broadcast = initial.Broadcast with { DestinationPubSubOptIn = true } }, Configuration().GetSection("Router"));

        input.Broadcast.DestinationPubSubOptIn.Should().BeTrue();
    }

    [Fact]
    public void The_router_section_binds_the_exact_foreign_source_key_count_and_sha256()
    {
        var sha = new string('A', 64);
        var input = InstanceMoveGateConfiguration.Bind(Input(), Configuration("2", sha).GetSection("Router"));

        input.Settings.AllowedForeignSourceKeyCount.Should().Be(2);
        input.Settings.AllowedForeignSourceKeyListingSha256.Should().Be(sha);
    }

    [Fact]
    public async Task The_bound_budget_reaches_the_inventory_and_the_gate_reason()
    {
        var generation = new ServerGeneration("run", "replication");
        var initial = Input();
        var input = initial with
        {
            Source = initial.Source with
            {
                Inventory = (limit, _, _) => throw new InstanceForeignSourceKeyListingLimitException(limit!.Value),
                ReadGeneration = _ => Task.FromResult<ServerGeneration?>(generation),
            },
            Destination = initial.Destination with
            {
                Inventory = (limit, _, _) => limit is null ? Task.FromResult((new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []), false)) : throw new InvalidOperationException("unexpected budget"),
                ReadGeneration = _ => Task.FromResult<ServerGeneration?>(generation),
            },
        };
        var configured = InstanceMoveGateConfiguration.Bind(input, Configuration(bytes: "11").GetSection("Router"));

        var failures = await InstanceMoveGates.BeforeStartAsync(configured, new StageDriverOptions(), TestContext.Current.CancellationToken);

        failures.Failures.Should().ContainSingle().Which.Reason.Should().Be("foreign_source_key_listing_budget_exceeded:limit_bytes=11");
    }

    [Theory]
    [InlineData("-1", null, null)]
    [InlineData("2", null, null)]
    [InlineData("0", "not-a-hash", null)]
    [InlineData("0", null, "-1")]
    public void Incomplete_or_invalid_settings_fail_closed(string count, string? sha, string? bytes)
    {
        var read = () => InstanceMoveGateConfiguration.Bind(Input(), Configuration(count, sha, bytes).GetSection("Router"));

        read.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void The_allowed_keys_bind_from_their_lists_and_default_to_none()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:AllowedSourceKeys:0"] = "router:inventory",
            ["Router:InstanceMove:AllowedSourceKeys:1"] = "tmp:x",
            ["Router:InstanceMove:AllowedDestinationKeys:0"] = "router:inventory",
        }).Build();

        var bound = InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings;
        var none = InstanceMoveGateConfiguration.Bind(Input(), Configuration().GetSection("Router")).Settings;

        bound.AllowedSourceKeys.Should().Equal("router:inventory", "tmp:x");
        bound.AllowedDestinationKeys.Should().Equal("router:inventory");
        none.AllowedSourceKeys.Should().BeNull();
        none.AllowedDestinationKeys.Should().BeNull();
    }

    [Theory]
    [InlineData("AllowedSourceKeys")]
    [InlineData("AllowedDestinationKeys")]
    public void An_empty_allowed_key_fails_closed(string setting)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { [$"Router:InstanceMove:{setting}:0"] = "" }).Build();

        var read = () => InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData("AllowedSourceKeys")]
    [InlineData("AllowedDestinationKeys")]
    public void A_single_string_where_a_list_is_required_fails_at_startup_and_names_the_setting(string setting)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { [$"Router:InstanceMove:{setting}"] = "router:inventory" }).Build();

        var read = () => InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage($"*Router:InstanceMove:{setting}*list*");
    }

    [Theory]
    [InlineData("AllowedSourceKeys")]
    [InlineData("AllowedDestinationKeys")]
    public void A_single_string_beside_indexed_entries_from_another_provider_fails_at_startup(string setting)
    {
        var configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { [$"Router:InstanceMove:{setting}:0"] = "router:inventory" })
            .AddInMemoryCollection(new Dictionary<string, string?> { [$"Router:InstanceMove:{setting}"] = "tmp:x" })
            .Build();

        var read = () => InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage($"*Router:InstanceMove:{setting}*list*");
    }

    [Theory]
    [InlineData("1.5", "99", true)]
    [InlineData("0.5", "99", false)]
    [InlineData("1.5", "-1", false)]
    public void The_capacity_margin_binds_inside_the_router_and_rejects_invalid_settings(string growth, string reserve, bool valid)
    {
        var config = Configuration(growth: growth, reserve: reserve).GetSection("Router");
        var bind = () => InstanceMoveGateConfiguration.Bind(Input(), config);
        if (!valid)
        {
            bind.Should().Throw<InvalidOperationException>();
            return;
        }

        var settings = bind().Settings;
        settings.CapacityGrowthFactor.Should().Be(1.5m);
        settings.CapacityReserveBytes.Should().Be(99);
    }

    [Fact]
    public void The_leftover_caps_default_to_zero_so_that_an_unset_section_tolerates_nothing()
    {
        var settings = InstanceMoveGateConfiguration.Bind(Input(), Configuration().GetSection("Router")).Settings;

        settings.MaxInPlaceKeys.Should().Be(0);
        settings.MaxInPlacePercent.Should().Be(0);
        settings.InPlaceCap(1_000_000).Should().Be(0);
        settings.RequireExpiry.Should().BeTrue("a leftover is tolerated only with an expiry unless the operator says otherwise");
        settings.LogKeyNames.Should().BeFalse("key names may hold personal data");
    }

    [Theory]
    [InlineData("false", "true", false, true)]
    [InlineData("true", "false", true, false)]
    public void The_router_section_binds_the_expiry_requirement_and_the_key_name_logging(string requireExpiry, string logKeyNames, bool expectedExpiry, bool expectedNames)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:RequireExpiry"] = requireExpiry,
            ["Router:InstanceMove:Leftovers:LogKeyNames"] = logKeyNames,
        }).Build();

        var settings = InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings;

        settings.RequireExpiry.Should().Be(expectedExpiry);
        settings.LogKeyNames.Should().Be(expectedNames);
    }

    [Fact]
    public void The_router_section_binds_the_leftover_caps_under_InstanceMove_Leftovers()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxInPlaceKeys"] = "7",
            ["Router:InstanceMove:Leftovers:MaxInPlacePercent"] = "2.5",
        }).Build();

        var settings = InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings;

        settings.MaxInPlaceKeys.Should().Be(7);
        settings.MaxInPlacePercent.Should().Be(2.5m);
    }

    [Theory]
    [InlineData("-1", "0")]
    [InlineData("0", "-0.5")]
    [InlineData("0", "100.5")]
    [InlineData("-3", "101")]
    public void A_negative_cap_or_a_percent_above_100_is_refused_at_startup_with_a_message_that_names_the_settings(string keys, string percent)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxInPlaceKeys"] = keys,
            ["Router:InstanceMove:Leftovers:MaxInPlacePercent"] = percent,
        }).Build();

        var read = () => InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage("*Router:InstanceMove:Leftovers*MaxInPlaceKeys*MaxInPlacePercent*0 to 100*");
    }

    [Theory]
    [InlineData("0", "100")]
    [InlineData("0", "0")]
    [InlineData("1", "0.01")]
    public void The_limits_of_the_leftover_caps_are_valid(string keys, string percent)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxInPlaceKeys"] = keys,
            ["Router:InstanceMove:Leftovers:MaxInPlacePercent"] = percent,
        }).Build();

        InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings.LeftoversAreValid.Should().BeTrue();
    }

    [Theory]
    [InlineData(0, 0, 1000, 0)]
    [InlineData(10, 0, 1000, 10)]
    [InlineData(0, 5, 1000, 50)]
    [InlineData(10, 5, 1000, 50)]
    [InlineData(80, 5, 1000, 80)]
    [InlineData(0, 0.5, 1000, 5)]
    [InlineData(0, 0.5, 999, 4)]
    [InlineData(3, 0.5, 10, 3)]
    [InlineData(0, 50, 0, 0)]
    [InlineData(0, 100, 7, 7)]
    public void The_effective_cap_is_the_larger_of_the_count_and_the_percent_of_the_movable_keys_rounded_down(long keys, double percent, long movable, long expected)
    {
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = keys, MaxInPlacePercent = (decimal)percent };

        settings.InPlaceCap(movable).Should().Be(expected);
    }

    [Fact]
    public void The_unclaimed_caps_default_to_zero_and_tolerate_nothing_so_an_unset_section_changes_nothing()
    {
        var settings = InstanceMoveGateConfiguration.Bind(Input(), Configuration().GetSection("Router")).Settings;

        settings.MaxUnclaimedKeys.Should().Be(0);
        settings.MaxUnclaimedPercent.Should().Be(0);
        settings.UnclaimedCap(1_000_000).Should().Be(0);
        settings.UnclaimedEnabled.Should().BeFalse();
        settings.InPlaceEnabled.Should().BeFalse();
    }

    [Fact]
    public void The_router_section_binds_the_unclaimed_caps_under_InstanceMove_Leftovers_apart_from_the_in_place_ones()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxUnclaimedKeys"] = "9",
            ["Router:InstanceMove:Leftovers:MaxUnclaimedPercent"] = "1.5",
        }).Build();

        var settings = InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings;

        settings.MaxUnclaimedKeys.Should().Be(9);
        settings.MaxUnclaimedPercent.Should().Be(1.5m);
        settings.UnclaimedEnabled.Should().BeTrue();
        settings.InPlaceEnabled.Should().BeFalse("an unclaimed cap tolerates no in-place key");
        settings.MaxInPlaceKeys.Should().Be(0);
    }

    [Theory]
    [InlineData("-1", "0")]
    [InlineData("0", "-0.5")]
    [InlineData("0", "100.5")]
    [InlineData("-3", "101")]
    public void A_negative_unclaimed_cap_or_a_percent_above_100_is_refused_at_startup_with_a_message_that_names_the_settings(string keys, string percent)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxUnclaimedKeys"] = keys,
            ["Router:InstanceMove:Leftovers:MaxUnclaimedPercent"] = percent,
        }).Build();

        var read = () => InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router"));

        read.Should().Throw<InvalidOperationException>().WithMessage("*Router:InstanceMove:Leftovers*MaxUnclaimedKeys*MaxUnclaimedPercent*0 to 100*");
    }

    [Theory]
    [InlineData("0", "100")]
    [InlineData("0", "0")]
    [InlineData("1", "0.01")]
    public void The_limits_of_the_unclaimed_caps_are_valid(string keys, string percent)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:MaxUnclaimedKeys"] = keys,
            ["Router:InstanceMove:Leftovers:MaxUnclaimedPercent"] = percent,
        }).Build();

        InstanceMoveGateConfiguration.Bind(Input(), configuration.GetSection("Router")).Settings.LeftoversAreValid.Should().BeTrue();
    }

    [Theory]
    [InlineData(0, 0, 1000, 0)]
    [InlineData(10, 0, 1000, 10)]
    [InlineData(0, 5, 1000, 50)]
    [InlineData(10, 5, 1000, 50)]
    [InlineData(80, 5, 1000, 80)]
    [InlineData(0, 0.5, 999, 4)]
    [InlineData(3, 0.5, 10, 3)]
    [InlineData(0, 50, 0, 0)]
    [InlineData(0, 100, 7, 7)]
    public void The_effective_unclaimed_cap_is_the_larger_of_the_count_and_the_percent_of_the_movable_keys_rounded_down(long keys, double percent, long movable, long expected)
    {
        var settings = new InstanceMoveGateSettings { MaxUnclaimedKeys = keys, MaxUnclaimedPercent = (decimal)percent, MaxInPlaceKeys = 99 };

        settings.UnclaimedCap(movable).Should().Be(expected, "the in-place cap has no part in it");
        settings.NeedsDistinctBase.Should().Be(percent > 0);
    }

    [Fact]
    public void Foreign_keys_are_not_accepted_and_have_no_limit_unless_set()
    {
        var settings = InstanceMoveGateConfiguration.Read(Configuration().GetSection("Router"));

        settings.AcceptForeignKeys.Should().BeFalse();
        settings.MaxForeignKeys.Should().BeNull();
        settings.AdvertisedLeftoverCaps.Should().BeNull();
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData("5", 5L)]
    public void The_router_section_binds_the_foreign_key_settings(string? limit, long? expected)
    {
        var settings = InstanceMoveGateConfiguration.Read(Foreign("true", limit).GetSection("Router"));

        settings.AcceptForeignKeys.Should().BeTrue();
        settings.MaxForeignKeys.Should().Be(expected);
        settings.LeftoversAreValid.Should().BeTrue();
    }

    [Theory]
    [InlineData(null, "3", null, "MaxForeignKeys needs AcceptForeignKeys")]
    [InlineData("false", "3", null, "MaxForeignKeys needs AcceptForeignKeys")]
    [InlineData("true", "0", null, "MaxForeignKeys must be above zero")]
    [InlineData("true", "-1", null, "MaxForeignKeys must be above zero")]
    [InlineData("true", "", null, "MaxForeignKeys is empty or not a single number")]
    [InlineData("true", " ", null, "MaxForeignKeys is empty or not a single number")]
    [InlineData("true", null, "1", "AcceptForeignKeys cannot be combined with a positive AllowedForeignSourceKeyCount")]
    public void A_refused_foreign_key_setting_stops_the_startup_and_names_its_own_settings(string? accept, string? limit, string? approved, string expected)
    {
        var configuration = Foreign(accept, limit, approved);

        var read = () => InstanceMoveGateConfiguration.Read(configuration.GetSection("Router"));

        var message = read.Should().Throw<InvalidOperationException>().Which.Message;
        message.Should().StartWith("Router:InstanceMove:Leftovers").And.Contain(expected);
        foreach (var setting in new[] { "MaxForeignKeys", "AcceptForeignKeys", "AllowedForeignSourceKeyCount" })
        {
            message.Contains(setting, StringComparison.Ordinal).Should().Be(expected.Contains(setting, StringComparison.Ordinal), setting);
        }
    }

    [Fact]
    public void An_absent_foreign_key_limit_is_no_limit() =>
        InstanceMoveGateConfiguration.Read(Foreign("true", null).GetSection("Router")).MaxForeignKeys.Should().BeNull();

    [Theory]
    [InlineData("[5]")]
    [InlineData("[]")]
    [InlineData("{ \"Value\": 5 }")]
    public void A_structured_foreign_key_limit_stops_the_startup_and_names_the_setting(string limit)
    {
        var read = () => InstanceMoveGateConfiguration.Read(ForeignJson($", \"MaxForeignKeys\": {limit}"));

        read.Should().Throw<InvalidOperationException>().Which.Message.Should().StartWith("Router:InstanceMove:Leftovers").And.Contain("MaxForeignKeys");
    }

    [Theory]
    [InlineData("")]
    [InlineData(", \"MaxForeignKeys\": null")]
    public void A_null_or_absent_foreign_key_limit_in_json_is_no_limit(string limit) =>
        InstanceMoveGateConfiguration.Read(ForeignJson(limit)).MaxForeignKeys.Should().BeNull();

    [Theory]
    [InlineData(null, null, 1, 1, 1)]
    [InlineData("0", null, 1, 0, 1)]
    [InlineData(null, "2", 1, 1, 2)]
    [InlineData("3", " 2 ", null, 3, 2)]
    [InlineData(null, null, null, null, null)]
    public void Each_side_takes_its_own_count_before_the_shared_one(string? source, string? destination, int? shared, int? expectedSource, int? expectedDestination)
    {
        var state = InstanceMoveGateConfiguration.BindReplicas(new KeyMoveStateOptions { ExpectedReplicasPerMaster = shared }, Replicas(source, destination));

        state.For(RecordSide.Src).ExpectedReplicasPerMaster.Should().Be(expectedSource);
        state.For(RecordSide.Dst).ExpectedReplicasPerMaster.Should().Be(expectedDestination);
        state.For(RecordSide.Src).ExpectedReplicasFromSettings.Should().Be(source is not null);
        state.For(RecordSide.Dst).ExpectedReplicasFromSettings.Should().Be(destination is not null);
    }

    [Theory]
    [InlineData("Source", "")]
    [InlineData("Source", " ")]
    [InlineData("Source", "-1")]
    [InlineData("Destination", "one")]
    [InlineData("Destination", "1.5")]
    public void A_count_that_is_not_a_whole_number_is_refused_with_its_path(string side, string value)
    {
        var router = side == "Source" ? Replicas(value, null) : Replicas(null, value);

        var read = () => InstanceMoveGateConfiguration.Read(router);

        read.Should().Throw<InvalidOperationException>().Which.Message.Should().StartWith($"Router:InstanceMove:{side}:ExpectedReplicasPerMaster ");
    }

    [Theory]
    [InlineData("Source", "")]
    [InlineData("Source", " ")]
    [InlineData("Source", "0")]
    [InlineData("Destination", "-1")]
    [InlineData("Destination", "1.5")]
    [InlineData("Destination", "4gb")]
    public void A_capacity_that_is_not_a_positive_whole_number_is_refused_with_its_path(string side, string value)
    {
        var router = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            [$"Router:InstanceMove:{side}:MemoryCapacityBytes"] = value,
        }).Build().GetSection("Router");

        var read = () => InstanceMoveGateConfiguration.Read(router);

        read.Should().Throw<InvalidOperationException>().Which.Message.Should().StartWith($"Router:InstanceMove:{side}:MemoryCapacityBytes must be a positive whole number");
    }

    [Fact]
    public void A_capacity_that_also_holds_child_values_is_refused_with_its_path()
    {
        var router = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Source:MemoryCapacityBytes"] = "100",
            ["Router:InstanceMove:Source:MemoryCapacityBytes:0"] = "50",
        }).Build().GetSection("Router");

        var read = () => InstanceMoveGateConfiguration.Read(router);

        read.Should().Throw<InvalidOperationException>().Which.Message.Should().StartWith("Router:InstanceMove:Source:MemoryCapacityBytes must be a positive whole number");
    }

    private static IConfigurationSection Replicas(string? source, string? destination) =>
        new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Source:ExpectedReplicasPerMaster"] = source,
            ["Router:InstanceMove:Destination:ExpectedReplicasPerMaster"] = destination,
        }).Build().GetSection("Router");

    private static IConfigurationSection ForeignJson(string limit)
    {
        using var json = new MemoryStream(System.Text.Encoding.UTF8.GetBytes($"{{ \"Router\": {{ \"InstanceMove\": {{ \"Leftovers\": {{ \"AcceptForeignKeys\": true{limit} }} }} }} }}"));
        return new ConfigurationBuilder().AddJsonStream(json).Build().GetSection("Router");
    }

    private static IConfiguration Foreign(string? accept, string? limit, string? approved = null) =>
        new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Leftovers:AcceptForeignKeys"] = accept,
            ["Router:InstanceMove:Leftovers:MaxForeignKeys"] = limit,
            ["Router:InstanceMove:AllowedForeignSourceKeyCount"] = approved,
            ["Router:InstanceMove:AllowedForeignSourceKeyListingSha256"] = approved is null ? null : new string('A', 64),
        }).Build();

    private static InstanceMoveGateInput Input()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var side = new InstanceMoveGateSide(
            _ => Task.FromResult(ClaimRecord.From([])),
            (_, _) => Task.FromResult<StateRecord?>(null),
            (_, _, _) => throw new InvalidOperationException("unexpected inventory"),
            _ => throw new InvalidOperationException("unexpected preflight"),
            null,
            true,
            clock);
        var start = new StepInput(
            "group",
            LibraryTests.KeyMove.PlannerKit.State(KeyMoveStates.Copied),
            [],
            [],
            FlagVerdict.None,
            TimeSpan.Zero,
            clock.GetUtcNow(),
            null,
            null,
            null,
            TimeSpan.Zero,
            new RegisteredGroupFacts([]),
            _ => throw new InvalidOperationException("unexpected same-server preflight"),
            () => throw new InvalidOperationException("unexpected standard inventory"),
            () => throw new InvalidOperationException("unexpected drain"),
            () => throw new InvalidOperationException("unexpected residue inventory"),
            () => throw new InvalidOperationException("unexpected retire check"));
        return new InstanceMoveGateInput(
            start,
            side,
            side,
            [],
            [],
            [],
            new InstanceMoveBroadcast(InstanceBroadcast.Streams, InstanceBroadcast.Streams, false, false),
            new InstanceMaintainerPatterns("{old}:", null, "app:st:*", "app:st:", "app:st:stream"),
            true,
            true,
            clock)
        {
            AllowedRecords = LibraryTests.KeyMove.FakeAllowedKeyRecords.Empty("group"),
        };
    }

    private static IConfiguration Configuration(string? count = null, string? sha = null, string? bytes = null, string? growth = null, string? reserve = null) =>
        new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:AllowedForeignSourceKeyCount"] = count,
            ["Router:InstanceMove:AllowedForeignSourceKeyListingSha256"] = sha,
            ["Router:InstanceMove:ForeignSourceKeyListingMaxBytes"] = bytes,
            ["Router:InstanceMove:CapacityGrowthFactor"] = growth,
            ["Router:InstanceMove:CapacityReserveBytes"] = reserve,
        }).Build();
}
