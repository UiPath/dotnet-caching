using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Which keys of an inventory are accepted foreign keys, and which acknowledgement hashes are the router's own records.
public sealed class InstanceForeignKeyTests
{
    private const string AppPrefix = "app:";
    private const string Scope = "svc";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    [InlineData("set")]
    [InlineData("list")]
    [InlineData("zset")]
    [InlineData("stream")]
    public async Task A_foreign_key_of_a_native_type_is_accepted_and_leaves_the_foreign_listing(string type)
    {
        var inventory = await ReadAsync(Keys(("2.0.0_a", type)));

        inventory.ForeignLeftovers.Keys.Should().Equal(Convert.ToHexString("app:2.0.0_a"u8));
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignLeftover).Should().Be(1);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Invalid.Should().Be(0);
    }

    [Theory]
    [InlineData("shared:1", "string", "a scan pattern of a registered cache matches it")]
    [InlineData("claimed", "string", "a cache or set claims it")]
    [InlineData("2.0.0_mod", "ReJSON-RL", "a module type is no native type")]
    public async Task A_key_that_fails_the_safety_test_stays_foreign(string logical, string type, string because)
    {
        var inventory = await ReadAsync(Keys((logical, type)));

        inventory.ForeignLeftovers.Count.Should().Be(0, because);
        inventory.ForeignSourceKeys.Should().HaveCount(1, because);
    }

    [Fact]
    public async Task The_destination_accepts_no_foreign_key()
    {
        var inventory = await ReadAsync(Keys(("2.0.0_a", "string")), RecordSide.Dst);

        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(1);
    }

    [Fact]
    public async Task A_key_under_the_data_affix_is_no_accepted_foreign_key()
    {
        var inventory = await ReadAsync(Keys(("lib:orphan", "string")), registration: Registration() with { FinalScanPatterns = ["lib:orphan"] });

        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.Invalid.Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_acknowledgement_hash_of_an_unregistered_group_is_a_router_record_whether_foreign_keys_are_accepted_or_not(bool accept)
    {
        var inventory = await ReadAsync(Keys((Ack(Scope, "gone"), "hash")), registration: Registration() with { AcceptForeignKeys = accept });

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(1);
        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
    }

    [Theory]
    [InlineData("other", "gone", "hash")]
    [InlineData("svc", "gone", "string")]
    [InlineData("svc", "bad+group", "hash")]
    public async Task An_acknowledgement_name_of_another_scope_or_of_the_wrong_type_is_neither_a_router_record_nor_accepted(string scope, string group, string type)
    {
        var inventory = await ReadAsync(Keys((Ack(scope, group), type)));

        inventory.Classes.GetValueOrDefault(InstanceKeyClass.RouterRecord).Should().Be(0);
        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
    }

    [Theory]
    [InlineData("mg:{svc:gone}:sw")]
    [InlineData("mg:other")]
    [InlineData("lib:mg:other:x")]
    public async Task A_switch_record_of_an_unregistered_group_and_other_reserved_names_are_not_accepted(string logical)
    {
        var inventory = await ReadAsync(Keys((logical, "string")));

        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignLeftover).Should().Be(0);
    }

    [Theory]
    [InlineData(null, "mg:{_:gone}:ack", true)]
    [InlineData("svc", "mg:{svc:a:b}:ack", true)]
    [InlineData("a%3Ab", "mg:{a%253Ab:g}:ack", true)]
    [InlineData("svc", "mg:{svc:100%25}:ack", true)]
    [InlineData("svc", "mg:{svc:100%}:ack", false)]
    [InlineData("svc", "mg:{svc:}:ack", false)]
    [InlineData("svc", "mg:{svc:a}b}:ack", false)]
    [InlineData("svc", "mg:{svc:g}:sw", false)]
    [InlineData("svc", "mg:{svc:g}:ack2", false)]
    [InlineData("svc", "xmg:{svc:g}:ack", false)]
    [InlineData("svc", "mg:{svc:bad+group}:ack", false)]
    [InlineData("svc", "mg:{svc:a=b}:ack", false)]
    [InlineData("svc", "mg:{svc:a@b}:ack", false)]
    [InlineData("svc", "mg:{svc:a%7Bb}:ack", false)]
    public void Only_the_exact_encoded_form_of_the_own_scope_is_an_acknowledgement_name(string? scope, string name, bool expected)
    {
        RedisCutoverStore.IsAckRecordName(scope, name).Should().Be(expected);
    }

    [Fact]
    public async Task An_accepted_key_the_operator_allowed_is_left_out_and_never_counts()
    {
        var primary = Keys(("2.0.0_a", "string"), ("2.0.0_b", "string"));

        var inventory = await ReadAsync(primary, allowedKeys: ["2.0.0_a"]);

        inventory.ForeignLeftovers.Count.Should().Be(1);
        primary.LifetimeReads.Should().Equal(AppPrefix + "2.0.0_b");
    }

    [Fact]
    public async Task An_acknowledgement_hash_of_an_unregistered_group_may_still_be_listed_as_an_allowed_key()
    {
        var inventory = await ReadAsync(Keys((Ack(Scope, "gone"), "hash")), allowedKeys: [Ack(Scope, "gone")]);

        inventory.ForeignSourceKeys.Should().BeEmpty();
        Registration().AllowedKeyRefusal(InstanceInventoryScopeTests.SideOf(RecordSide.Src, AppPrefix, Substitute.For<IDatabase>()), Ack(Scope, "gone")).Should().BeNull("an existing list keeps passing");
    }

    [Fact]
    public void The_fold_back_makes_accepted_foreign_keys_the_foreign_keys_they_were()
    {
        var inventory = new InstanceInventory(0, 0, ["BB"], new Dictionary<int, long>(), [])
        {
            ForeignSourceKeysCollected = true,
            ForeignLeftovers = new InstanceLeftovers(["AA"], [], new Dictionary<string, long>()),
        };

        inventory.WithForeignLeftoversAsBefore().ForeignSourceKeys.Should().Equal("AA", "BB");
        inventory.WithLeftoversAsBefore().ForeignSourceKeys.Should().Equal("AA", "BB");
    }

    [Fact]
    public void The_gauges_report_the_foreign_count_and_report_a_cap_only_when_there_is_a_limit()
    {
        const string group = "foreign-gauge-group";
        using var reader = new ProgressReader("group", group);

        KeyMoveTelemetry.RecordLeftovers(group, 4, null, KeyMoveTelemetry.ForeignKind);
        var unlimited = reader.Observe();
        KeyMoveTelemetry.RecordLeftovers(group, 4, 9, KeyMoveTelemetry.ForeignKind);
        var limited = reader.Observe();
        KeyMoveTelemetry.ForgetLeader(group);

        unlimited.Where(m => m.Name == KeyMoveTelemetry.LeftoverKeysInstrument).Select(m => (m.Value, m.Tags["kind"])).Should().Equal((4d, "foreign"));
        unlimited.Should().NotContain(m => m.Name == KeyMoveTelemetry.LeftoverCapInstrument);
        limited.Where(m => m.Name == KeyMoveTelemetry.LeftoverCapInstrument).Select(m => m.Value).Should().Equal(9d);
    }

    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    [InlineData("stream")]
    public async Task A_foreign_key_wrapped_as_a_whole_in_a_hash_tag_is_accepted_by_the_name_inside_it(string type)
    {
        var inventory = await ReadAsync(Raw("{app:old}", type));

        inventory.ForeignLeftovers.Keys.Should().Equal(Convert.ToHexString("{app:old}"u8));
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignLeftover).Should().Be(1);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Movable.Should().Be(0);
    }

    [Fact]
    public async Task A_wrapped_foreign_key_without_an_expiry_is_counted_as_one()
    {
        var primary = Raw("{app:old}", "string");
        primary.RemainingLifetimes["{app:old}"] = -1;

        var inventory = await ReadAsync(primary);

        (inventory.ForeignLeftovers.Count, inventory.ForeignLeftovers.NoTtl).Should().Be((1L, 1L));
    }

    [Theory]
    [InlineData("{app:st:items}", "stream", "it is a stream of the library")]
    [InlineData("{app:claimed}", "string", "a cache claims it")]
    [InlineData("{app:shared:1}", "string", "a scan pattern of a registered cache matches it")]
    [InlineData("{app:rows:1}", "string", "an in-place cache claims it")]
    [InlineData("{app:lib:orphan}", "string", "it is under the data affix")]
    [InlineData("{app:mg:other}", "string", "the name is reserved")]
    [InlineData("{app:pinned}", "string", "it is pinned")]
    [InlineData("{app:}", "string", "there is no name inside the tag")]
    [InlineData("{app:mod}", "ReJSON-RL", "a module type is no native type")]
    public async Task A_wrapped_key_that_fails_the_safety_test_stays_foreign(string key, string type, string because)
    {
        var inventory = await ReadAsync(Raw(key, type), registration: Wrapping());

        inventory.ForeignLeftovers.Count.Should().Be(0, because);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(1, because);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task A_wrapped_key_stays_foreign_on_the_destination_and_with_the_setting_off(bool destination, bool accept)
    {
        var primary = Raw("{app:old}", "string");

        var inventory = await ReadAsync(primary, destination ? RecordSide.Dst : RecordSide.Src, Registration() with { AcceptForeignKeys = accept });

        inventory.ForeignLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.ForeignSource).Should().Be(1);
        primary.LifetimeReads.Should().BeEmpty();
    }

    [Theory]
    [InlineData("{app:old}:x")]
    [InlineData("{app:old")]
    public async Task A_name_the_tagged_scan_does_not_take_is_not_read(string key)
    {
        var inventory = await ReadAsync(Raw(key, "string"));

        inventory.Classes.Should().BeEmpty();
    }

    private static InstanceKeyRegistration Wrapping() => Registration() with
    {
        StreamPatterns = ["st:*"],
        PinnedPatterns = ["pinned"],
        InPlaceLeftoverPatterns = [new InPlaceLeftoverPattern("rows", "rows:*")],
    };

    private static ScriptedPrimary Raw(string key, string type)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = new() { [key] = type };
        return primary;
    }

    private static string Ack(string scope, string group) => RedisCutoverStore.RecordNames(scope, group).Last();

    private static ScriptedPrimary Keys(params (string Logical, string Type)[] keys)
    {
        var primary = new ScriptedPrimary(First);
        primary.Databases[0] = keys.ToDictionary(key => (RedisKey)(AppPrefix + key.Logical), key => key.Type);
        return primary;
    }

    private static InstanceKeyRegistration Registration() => new(
        (_, _) => null,
        CacheClaims: (key, _) => key == "claimed",
        CacheScanPatterns: ["shared:*"],
        FinalScanPatterns: ["shared:*"],
        AcceptForeignKeys: true,
        RouterAckName: name => RedisCutoverStore.IsAckRecordName(Scope, name));

    private static Task<InstanceInventory> ReadAsync(ScriptedPrimary primary, RecordSide role = RecordSide.Src, InstanceKeyRegistration? registration = null, IReadOnlyList<string>? allowedKeys = null) =>
        ReaderOf(primary, role, registration, allowedKeys).ReadAsync(Budget, Ct);

    private static InstanceInventoryReader ReaderOf(ScriptedPrimary primary, RecordSide role = RecordSide.Src, InstanceKeyRegistration? registration = null, IReadOnlyList<string>? allowedKeys = null)
    {
        var raw = Substitute.For<IDatabase>();
        raw.Database.Returns(0);
        var side = InstanceInventoryScopeTests.SideOf(role, AppPrefix, raw);
        var time = new ManualTimeProvider();
        var scanner = new MasterScanner(() => [primary.Server], new ScriptedTopology(primary), 0, string.Empty, time, TimeSpan.Zero, attempts: 1);
        return new InstanceInventoryReader(scanner, side, raw, registration ?? Registration(), time, dependencyServers: () => [], allowedKeys: allowedKeys);
    }
}
