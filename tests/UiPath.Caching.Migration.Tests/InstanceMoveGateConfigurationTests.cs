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
