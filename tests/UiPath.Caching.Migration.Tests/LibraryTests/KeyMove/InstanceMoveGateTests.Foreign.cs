using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Foreign keys that expire by themselves: accepted on the source when the setting asks for it, up to a limit, and refused as before when it does not.
public sealed partial class InstanceMoveGateTests
{
    private const string ForeignAppPrefix = "app:";
    private const string ForeignScope = "svc";

    private static readonly EndPoint ForeignPrimary = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

    [Theory]
    [InlineData(null)]
    [InlineData(2L)]
    public async Task Version_keys_that_expire_and_acknowledgements_of_unregistered_groups_pass_with_the_setting_on(long? limit)
    {
        var settings = Accepting(limit);

        var inventory = await ReadForeignAsync(UpgradedSource(), settings);

        inventory.ForeignLeftovers.Count.Should().Be(2);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(9);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().BeEmpty();
    }

    [Fact]
    public async Task Foreign_keys_over_the_limit_are_refused_with_their_own_reason()
    {
        var settings = Accepting(1);
        var inventory = await ReadForeignAsync(UpgradedSource(), settings);

        var failures = await CheckAsync(WithSource(Ready(), inventory), settings);

        failures.Should().ContainSingle().Which.Reason.Should()
            .StartWith("foreign_over_cap:in_place=0/0,in_place_no_ttl=0,unclaimed=0/0,unclaimed_no_ttl=0,foreign=2/1,foreign_no_ttl=0,base=0,caches=,in_place_listing=")
            .And.EndWith(",foreign_listing=" + inventory.ForeignLeftovers.Digest);
    }

    [Fact]
    public async Task With_the_setting_off_the_version_keys_are_foreign_keys_and_the_acknowledgements_are_not()
    {
        var settings = new InstanceMoveGateSettings();
        var primary = UpgradedSource();

        var inventory = await ReadForeignAsync(primary, settings);

        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignLeftover).Should().Be(0);
        primary.LifetimeReads.Should().BeEmpty("no expiry is asked when nothing accepts a foreign key");
        var failure = (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().ContainSingle().Which;
        failure.Reason.Should().StartWith("invalid=0,foreign_source_keys=2,in_place=0/0,in_place_no_ttl=0,unclaimed=0/0,unclaimed_no_ttl=0,base=0,listing=");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task A_foreign_key_without_an_expiry_blocks_the_start_only_when_the_expiry_is_required(bool requireExpiry, bool passes)
    {
        var settings = Accepting(5) with { RequireExpiry = requireExpiry };
        var primary = ForeignKeys(("2.0.0_a", "string"), ("2.0.0_b", "string"));
        primary.RemainingLifetimes[ForeignAppPrefix + "2.0.0_b"] = -1;

        var failures = await CheckAsync(WithSource(Ready(), await ReadForeignAsync(primary, settings)), settings);

        if (passes)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().StartWith("invalid=0,foreign_source_keys=0,in_place=0/0,in_place_no_ttl=0,unclaimed=0/0,unclaimed_no_ttl=0,foreign=2/5,foreign_no_ttl=1,base=0,listing=");
        }
    }

    [Fact]
    public async Task With_no_limit_the_gate_line_prints_a_star()
    {
        var settings = Accepting(null);
        var primary = ForeignKeys(("2.0.0_a", "string"));
        primary.RemainingLifetimes[ForeignAppPrefix + "2.0.0_a"] = -1;

        var failures = await CheckAsync(WithSource(Ready(), await ReadForeignAsync(primary, settings)), settings);

        failures.Should().ContainSingle().Which.Reason.Should().Contain(",foreign=1/*,foreign_no_ttl=1,");
    }

    [Fact]
    public async Task A_number_of_foreign_keys_that_changes_between_the_two_reads_of_a_start_passes_under_the_limit()
    {
        var settings = Accepting(5);
        var first = await ReadForeignAsync(ForeignKeys(("2.0.0_a", "string")), settings);
        var second = await ReadForeignAsync(ForeignKeys(("2.0.0_a", "string"), ("2.0.0_b", "string"), ("2.0.0_c", "string")), settings);
        var reads = 0;
        var ready = Ready();
        var input = ready with { Source = ready.Source with { Inventory = (_, _, _) => Task.FromResult(++reads == 1 ? (first, true) : (second, false)) } };

        var failures = await CheckAsync(input, settings);

        reads.Should().BeGreaterThan(1);
        failures.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_start_alert_names_the_accepted_foreign_keys_only_when_asked(bool logKeyNames)
    {
        var settings = Accepting(30) with { LogKeyNames = logKeyNames };
        var primary = ForeignKeys([.. Enumerable.Range(1, 25).Select(number => ($"2.0.0_key:{number:D2}", "string"))]);
        var input = WithSource(Ready(), await ReadForeignAsync(primary, settings)) with { Settings = settings with { CapacityReserveBytes = 10 } };

        var decision = await InstanceMoveGates.BeforeStartAsync(WithViews(input), new StageDriverOptions(), Ct);

        decision.Failures.Should().NotContain(failure => failure.Gate == SourceInventoryGate);
        var alert = decision.Leftovers!.AlertFor(gatePassed: true, bound: true)!;
        alert.Code.Should().Be("instance_leftovers_tolerated");
        alert.Detail.Should().Contain("foreign=25/30,");
        decision.Leftovers.Detail.Should().NotContain("2.0.0_key", "the refusal reason and the close alert never carry a name");
        if (logKeyNames)
        {
            var expected = Enumerable.Range(1, 20).Select(number => $"{ForeignAppPrefix}2.0.0_key:{number:D2}");
            alert.Detail.Should().EndWith(",foreign_keys=" + System.Text.Json.JsonSerializer.Serialize(expected));
        }
        else
        {
            alert.Detail.Should().NotContain("2.0.0_key").And.NotContain("foreign_keys=");
        }
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData(2L, false)]
    [InlineData(1L, true)]
    public async Task The_close_never_refuses_an_accepted_foreign_key_and_reports_growth_only_past_a_limit(long? limit, bool grew)
    {
        var settings = Accepting(limit);
        var inventory = await ReadForeignAsync(ForeignKeys(("2.0.0_a", "string"), ("2.0.0_b", "string")), settings);
        inventory = inventory with { Residue = new Dictionary<string, long>() };

        var decision = await InstanceMoveGates.CloseDecisionAsync(CloseInput(inventory, settings), Ct);

        decision.Failures.Should().BeEmpty();
        decision.Leftovers!.AlertFor(gatePassed: true, bound: true)?.Code.Should().Be(grew ? "instance_leftovers_grew" : null);
    }

    [Fact]
    public async Task The_copy_gate_asks_the_reader_for_foreign_keys_as_before()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, target) = CopyCase();
        input = Recording(input, requests) with { Settings = Accepting(null) with { CapacityReserveBytes = 10 } };

        await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        requests.Where(read => read.Role == RecordSide.Src).Should().NotBeEmpty().And.OnlyContain(read => read.Request.ForeignAsBefore);
    }

    private static InstanceMoveGateSettings Accepting(long? limit) => new() { AcceptForeignKeys = true, MaxForeignKeys = limit };

    // Two version keys of an earlier build, and the acknowledgement hashes of nine groups that are registered no longer.
    private static ScriptedPrimary UpgradedSource() => ForeignKeys(
    [
        ("2.0.0_Prices::537", "string"),
        ("2.0.0_Prices::538", "string"),
        .. Enumerable.Range(1, 9).Select(number => (RedisCutoverStore.RecordNames(ForeignScope, $"gone:{number}").Last(), "hash")),
    ]);

    private static ScriptedPrimary ForeignKeys(params (string Logical, string Type)[] keys)
    {
        var primary = new ScriptedPrimary(ForeignPrimary);
        primary.Databases[0] = keys.ToDictionary(key => (RedisKey)(ForeignAppPrefix + key.Logical), key => key.Type);
        return primary;
    }

    private static Task<InstanceInventory> ReadForeignAsync(ScriptedPrimary primary, InstanceMoveGateSettings settings)
    {
        var raw = Substitute.For<IDatabase>();
        raw.Database.Returns(0);
        var side = InstanceInventoryScopeTests.SideOf(RecordSide.Src, ForeignAppPrefix, raw);
        var time = new ManualTimeProvider();
        var scanner = new MasterScanner(() => [primary.Server], new ScriptedTopology(primary), 0, string.Empty, time, TimeSpan.Zero, attempts: 1);
        var registration = new InstanceKeyRegistration(
            (_, _) => null,
            FinalScanPatterns: [],
            AcceptForeignKeys: settings.AcceptForeignKeys,
            RouterAckName: name => RedisCutoverStore.IsAckRecordName(ForeignScope, name));
        return ReadGenerationAsync(new InstanceInventoryReader(scanner, side, raw, registration, time, dependencyServers: () => []));

        static async Task<InstanceInventory> ReadGenerationAsync(InstanceInventoryReader reader) =>
            await reader.ReadAsync(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, Ct) with { Generation = Generation };
    }
}
