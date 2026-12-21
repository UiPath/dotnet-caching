using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A key under the data affix that no cache claims and no scan of the move can select may stay on the source up to a cap. Any other key keeps its class.
public sealed class InstanceUnclaimedLeftoverTests
{
    private const string AppPrefix = "app:";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("string")]
    [InlineData("hash")]
    [InlineData("set")]
    [InlineData("list")]
    [InlineData("zset")]
    public async Task An_orphan_of_a_native_type_under_the_data_affix_is_an_unclaimed_leftover_and_no_invalid_key(string type)
    {
        var inventory = await ReadAsync(Keys(("lib:orphan:1", type)));

        inventory.UnclaimedLeftovers.Count.Should().Be(1);
        inventory.UnclaimedLeftovers.InvalidKeys.Should().Equal(inventory.UnclaimedLeftovers.Keys, "an orphan was an invalid key before the class existed");
        inventory.Invalid.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.UnclaimedLeftover).Should().Be(1);
        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.Movable.Should().Be(0);
    }

    [Theory]
    [InlineData("lib:pat:1", "string", "a final-format scan pattern matches it (R1)")]
    [InlineData("lib:claimed", "string", "a cache claims it, in conflict or not")]
    [InlineData("lib:orphan:mod", "ReJSON-RL", "a module type is no native type")]
    [InlineData("lib:orphan:wrong", "vectorset", "a vector set is no native type")]
    public async Task A_key_under_the_data_affix_that_fails_the_safety_test_stays_invalid(string logical, string type, string because)
    {
        var inventory = await ReadAsync(Keys((logical, type)));

        inventory.UnclaimedLeftovers.Count.Should().Be(0, because);
        inventory.Invalid.Should().Be(1, because);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.UnclaimedLeftover).Should().Be(0);
    }

    [Fact]
    public async Task A_key_outside_the_data_affix_is_no_unclaimed_leftover_and_stays_foreign()
    {
        var inventory = await ReadAsync(Keys(("other:orphan:1", "string")));

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
        inventory.Invalid.Should().Be(0);
    }

    [Fact]
    public async Task A_library_name_under_the_data_affix_is_no_unclaimed_leftover()
    {
        var inventory = await ReadAsync(Keys(("lib:lock:1", "string")));

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Lock).Should().Be(1);
        inventory.Invalid.Should().Be(0);
    }

    [Fact]
    public async Task An_in_place_leftover_under_the_data_affix_stays_an_in_place_leftover_beside_the_unclaimed_ones()
    {
        var inventory = await ReadAsync(Keys(("lib:rows:1", "string"), ("lib:orphan:1", "string")));

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.PerCache.Should().Equal(new Dictionary<string, long> { ["rows"] = 1 });
        inventory.UnclaimedLeftovers.Count.Should().Be(1);
        inventory.Invalid.Should().Be(0);
    }

    [Fact]
    public async Task The_destination_tolerates_no_unclaimed_leftover_and_stays_strict()
    {
        var inventory = await ReadAsync(Keys(("lib:orphan:1", "string")), RecordSide.Dst);

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.Invalid.Should().Be(1);
    }

    [Fact]
    public async Task A_registration_that_gives_no_final_format_patterns_cannot_show_the_safety_test_and_classifies_as_before()
    {
        var inventory = await ReadAsync(Keys(("lib:orphan:1", "string")), registration: Registration() with { FinalScanPatterns = null });

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.Invalid.Should().Be(1);
    }

    [Fact]
    public async Task A_pinned_name_is_no_unclaimed_leftover()
    {
        var inventory = await ReadAsync(Keys(("lib:orphan:1", "string")), registration: Registration() with { PinnedPatterns = ["lib:orphan:*"] });

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
    }

    [Fact]
    public async Task The_inventory_lists_its_unclaimed_leftovers_sorted_and_distinct_as_hex_physical_names_with_no_cache()
    {
        var primary = Keys(("lib:orphan:2", "string"), ("lib:orphan:1", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "lib:orphan:2");

        var inventory = await ReadAsync(primary);

        inventory.UnclaimedLeftovers.Keys.Should().Equal(Convert.ToHexString("app:lib:orphan:1"u8), Convert.ToHexString("app:lib:orphan:2"u8));
        inventory.UnclaimedLeftovers.Count.Should().Be(2, "a key a SCAN returns twice is one key");
        inventory.UnclaimedLeftovers.PerCache.Should().Equal(new Dictionary<string, long> { [InstanceLeftovers.NoOwner] = 2 });
    }

    [Theory]
    [InlineData("string", -1L, true)]
    [InlineData("hash", -1L, true)]
    [InlineData("string", 60_000L, false)]
    [InlineData("hash", 0L, false)]
    public async Task An_unclaimed_leftover_with_no_expiry_is_counted_apart_from_one_with_an_expiry(string type, long lifetime, bool noTtl)
    {
        var primary = Keys(("lib:orphan:1", type));
        primary.RemainingLifetimes[AppPrefix + "lib:orphan:1"] = lifetime;

        var inventory = await ReadAsync(primary);

        inventory.UnclaimedLeftovers.Count.Should().Be(1);
        inventory.UnclaimedLeftovers.NoTtl.Should().Be(noTtl ? 1 : 0);
        inventory.UnclaimedLeftovers.NoTtlKeys.Should().Equal(noTtl ? inventory.UnclaimedLeftovers.Keys : []);
    }

    [Fact]
    public async Task An_unclaimed_leftover_that_is_gone_when_its_expiry_is_read_is_skipped_like_any_vanished_key()
    {
        var primary = Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "string"));
        primary.RemainingLifetimes[AppPrefix + "lib:orphan:1"] = -2;

        var inventory = await ReadAsync(primary);

        inventory.UnclaimedLeftovers.Keys.Should().Equal(Convert.ToHexString("app:lib:orphan:2"u8));
    }

    [Fact]
    public async Task An_unclaimed_leftover_a_page_lists_twice_is_one_and_a_read_without_an_expiry_decides()
    {
        var primary = Keys(("lib:orphan:1", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "lib:orphan:1");
        primary.RemainingLifetimeSequences[AppPrefix + "lib:orphan:1"] = new Queue<long>([60_000, -1]);

        var inventory = await ReadAsync(primary);

        inventory.UnclaimedLeftovers.Count.Should().Be(1);
        inventory.UnclaimedLeftovers.NoTtl.Should().Be(1);
    }

    [Fact]
    public async Task A_listing_budget_of_zero_still_reads_an_unclaimed_leftover_and_never_fails_on_it()
    {
        var reader = ReaderOf(Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "hash")));

        var inventory = await reader.ReadAsync(0, Ct);

        inventory.UnclaimedLeftovers.Count.Should().Be(2);
        inventory.ForeignSourceKeys.Should().BeEmpty();
    }

    [Fact]
    public void An_unclaimed_listing_is_distinct_and_budgeted_and_counts_what_outgrows_the_budget_without_failing()
    {
        var listing = new InstanceLeftoverListing(128 + (4 * "app:lib:orphan:1".Length));
        listing.Add("app:lib:orphan:1", InstanceLeftovers.NoOwner, wasInvalid: true);
        listing.Add("app:lib:orphan:1", InstanceLeftovers.NoOwner, wasInvalid: true);
        listing.Add("app:lib:orphan:2", InstanceLeftovers.NoOwner, wasInvalid: true, noTtl: true);
        listing.Add("app:lib:orphan:2", InstanceLeftovers.NoOwner, wasInvalid: true);
        listing.Add("app:lib:orphan:3", InstanceLeftovers.NoOwner, wasInvalid: true);

        var leftovers = listing.ToLeftovers();

        leftovers.Keys.Should().Equal(Convert.ToHexString("app:lib:orphan:1"u8));
        leftovers.Unlisted.Should().Be(2);
        leftovers.Count.Should().Be(3);
        leftovers.NoTtl.Should().Be(1);
    }

    [Fact]
    public async Task With_no_cap_an_unclaimed_leftover_is_the_invalid_key_it_was_before_and_nothing_is_listed_apart()
    {
        var reader = ReaderOf(Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "hash")));

        var inventory = await reader.ReadAsBeforeAsync(Budget, Ct);

        inventory.UnclaimedLeftovers.Count.Should().Be(0);
        inventory.Invalid.Should().Be(2);
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.UnclaimedLeftover).Should().Be(0);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task Each_kind_of_leftover_is_read_as_before_only_when_no_cap_tolerates_it(bool inPlaceAsBefore, bool unclaimedAsBefore)
    {
        var reader = ReaderOf(Keys(("lib:rows:1", "string"), ("lib:orphan:1", "string")));

        var inventory = await reader.ReadAsBeforeAsync(Budget, inPlaceAsBefore, unclaimedAsBefore, Ct);

        inventory.InPlaceLeftovers.Count.Should().Be(inPlaceAsBefore ? 0 : 1);
        inventory.UnclaimedLeftovers.Count.Should().Be(unclaimedAsBefore ? 0 : 1);
        inventory.Invalid.Should().Be((inPlaceAsBefore ? 1 : 0) + (unclaimedAsBefore ? 1 : 0));
    }

    [Fact]
    public async Task An_unclaimed_key_the_operator_allowed_is_left_out_whatever_the_cap_and_never_counts_toward_it()
    {
        var allowed = new[] { "lib:orphan:1" };

        var tolerant = await ReaderOf(Primary(), allowedKeys: allowed).ReadAsync(Budget, Ct);
        var strict = await ReaderOf(Primary(), allowedKeys: allowed).ReadAsBeforeAsync(Budget, Ct);

        tolerant.UnclaimedLeftovers.Keys.Should().Equal(Convert.ToHexString("app:lib:orphan:2"u8));
        tolerant.Invalid.Should().Be(0);
        strict.Invalid.Should().Be(1, "the allowed key is left out as it always was; the other one counts");
        strict.UnclaimedLeftovers.Count.Should().Be(0);

        static ScriptedPrimary Primary() => Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "string"));
    }

    [Theory]
    [InlineData(true, true, 0)]
    [InlineData(true, false, 1)]
    [InlineData(false, true, 1)]
    [InlineData(false, false, 2)]
    public async Task The_expiry_is_read_only_for_the_leftovers_of_a_kind_some_cap_tolerates(bool inPlaceAsBefore, bool unclaimedAsBefore, int reads)
    {
        var primary = Keys(("lib:rows:1", "string"), ("lib:orphan:1", "string"));

        await ReaderOf(primary).ReadAsBeforeAsync(Budget, inPlaceAsBefore, unclaimedAsBefore, Ct);

        primary.LifetimeReads.Should().HaveCount(reads, "a key folded back to what it was before the kind existed is never asked for its expiry");
    }

    [Fact]
    public async Task An_allowed_unclaimed_key_is_never_asked_for_its_expiry_and_so_a_denied_PTTL_cannot_block_it()
    {
        var primary = Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "string"));

        var inventory = await ReaderOf(primary, allowedKeys: ["lib:orphan:1"]).ReadAsync(Budget, Ct);

        primary.LifetimeReads.Should().Equal([(RedisKey)(AppPrefix + "lib:orphan:2")], "only the key a cap could tolerate is read");
        inventory.UnclaimedLeftovers.Count.Should().Be(1);
    }

    [Fact]
    public async Task With_no_cap_and_an_allowed_orphan_no_expiry_is_read_at_all()
    {
        var primary = Keys(("lib:orphan:1", "string"), ("lib:orphan:2", "hash"));

        var inventory = await ReaderOf(primary, allowedKeys: ["lib:orphan:1"]).ReadAsBeforeAsync(Budget, Ct);

        primary.LifetimeReads.Should().BeEmpty();
        inventory.Invalid.Should().Be(1);
    }
    [Fact]
    public async Task A_key_an_in_place_cache_may_claim_because_its_parser_or_predicate_throws_is_no_unclaimed_leftover()
    {
        var registration = Registration() with
        {
            InPlaceLeftoverPatterns = [new InPlaceLeftoverPattern("rows", "lib:rows:*", _ => throw new InvalidOperationException("no")), new InPlaceLeftoverPattern("rows", "lib:clean:*", _ => false)],
        };

        var inventory = await ReadAsync(Keys(("lib:rows:1", "string"), ("lib:clean:1", "string"), ("lib:orphan:1", "string")), registration: registration);

        inventory.Invalid.Should().Be(1, "the key a cache cannot rule out stays the invalid key it was");
        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.UnclaimedLeftovers.Count.Should().Be(2, "a cache that cleanly does not claim a key leaves it unclaimed");
    }

    [Fact]
    public async Task The_in_place_ownership_of_a_key_is_asked_once_so_a_failure_cannot_become_a_rejection_on_a_second_ask()
    {
        var calls = 0;
        var registration = Registration() with
        {
            InPlaceLeftoverPatterns = [new InPlaceLeftoverPattern("rows", "lib:orphan:*", _ => ++calls == 1 ? throw new InvalidOperationException("first") : false)],
        };

        var inventory = await ReadAsync(Keys(("lib:orphan:1", "string")), registration: registration);

        calls.Should().Be(1, "each key is asked once");
        inventory.Invalid.Should().Be(1, "the failure keeps the key out of the unclaimed class");
        inventory.UnclaimedLeftovers.Count.Should().Be(0);
    }

    [Fact]
    public void The_host_gives_the_registration_the_cache_question_as_it_is_so_that_a_failure_stays_a_failure()
    {
        var cache = RegisteredTraitsTests.Cache("rows") with { ParseInPlace = _ => throw new InvalidOperationException("no") };
        var pattern = InstanceMoveHost.InPlaceLeftoverPatternsOf([cache], ["g1"]).Single();

        pattern.Claims!.Invoking(claims => claims("l:rows:1")).Should().Throw<InvalidOperationException>();
        InstanceMoveHost.InPlaceLeftoverPatternsOf([RegisteredTraitsTests.Cache("rows") with { OwnsInPlace = _ => false }], ["g1"]).Single().Claims!("l:rows:1").Should().BeFalse("a predicate that says no is an answer");
    }
    [Fact]
    public async Task The_distinct_movable_count_is_the_base_of_the_unclaimed_percent_too()
    {
        var primary = Keys(("lib:fin:1", "string"), ("lib:fin:2", "string"), ("lib:orphan:1", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "lib:fin:1");
        var reader = ReaderOf(primary);

        var distinct = await reader.ReadDistinctAsync(Budget, Ct);

        distinct.CapBase.Should().Be(2);
        distinct.UnclaimedLeftovers.Count.Should().Be(1);
    }

    [Fact]
    public void The_unclaimed_fold_back_counts_every_unclaimed_leftover_as_an_invalid_key_and_leaves_the_in_place_ones()
    {
        var inventory = new InstanceInventory(0, 1, [], new Dictionary<int, long>(), [])
        {
            UnclaimedLeftovers = new InstanceLeftovers(["AA", "BB"], ["AA", "BB"], new Dictionary<string, long>()) { Unlisted = 3 },
            InPlaceLeftovers = new InstanceLeftovers(["CC"], ["CC"], new Dictionary<string, long> { ["rows"] = 1 }),
        };

        inventory.WithUnclaimedLeftoversAsBefore().Invalid.Should().Be(6);
        inventory.WithInPlaceLeftoversAsBefore().Invalid.Should().Be(2);
        inventory.WithLeftoversAsBefore().Invalid.Should().Be(7);
    }

    [Fact]
    public void The_gauges_report_the_unclaimed_count_and_cap_per_group_beside_the_in_place_ones_until_the_leader_stops_leading_it()
    {
        const string group = "unclaimed-gauge-group";
        using var reader = new ProgressReader("group", group);

        KeyMoveTelemetry.RecordLeftovers(group, 7, 10);
        KeyMoveTelemetry.RecordLeftovers(group, 2, 3, KeyMoveTelemetry.UnclaimedKind);
        var observed = reader.Observe();
        KeyMoveTelemetry.ForgetLeader(group);
        var forgotten = reader.Observe();

        observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverKeysInstrument).Select(m => (m.Value, m.Tags["kind"])).Should().BeEquivalentTo([(7d, "in_place"), (2d, "unclaimed")]);
        observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverCapInstrument).Select(m => (m.Value, m.Tags["kind"])).Should().BeEquivalentTo([(10d, "in_place"), (3d, "unclaimed")]);
        forgotten.Where(m => m.Name is KeyMoveTelemetry.LeftoverKeysInstrument or KeyMoveTelemetry.LeftoverCapInstrument).Should().BeEmpty();
    }

    private static ScriptedPrimary Keys(params (string Logical, string Type)[] keys)
    {
        var primary = new ScriptedPrimary(First);
        var database = new Dictionary<RedisKey, string>();
        foreach (var (logical, type) in keys)
        {
            database[AppPrefix + logical] = type;
        }

        primary.Databases[0] = database;
        return primary;
    }

    // One cache, rows, whose final-format keys are lib:fin:*, a final-format pattern, lib:pat:*, that nothing claims, a name a cache claims in conflict, lib:claimed, and library locks under the affix, lib:lock:*.
    private static InstanceKeyRegistration Registration() => new(
        (key, type) => key.StartsWith("lib:fin:", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "rows" : null,
        LockPatterns: ["lib:lock:*"],
        CacheClaims: (key, _) => key.StartsWith("lib:fin:", StringComparison.Ordinal) || key == "lib:claimed",
        CacheScanPatterns: ["lib:fin:*", "lib:pat:*", "shared:*"],
        FinalScanPatterns: ["lib:fin:*", "lib:pat:*", "shared:*"],
        InPlaceLeftoverPatterns: [new InPlaceLeftoverPattern("rows", "lib:rows:*")]);

    private static Task<InstanceInventory> ReadAsync(ScriptedPrimary primary, RecordSide role = RecordSide.Src, InstanceKeyRegistration? registration = null) =>
        ReaderOf(primary, role, registration).ReadAsync(Budget, Ct);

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
