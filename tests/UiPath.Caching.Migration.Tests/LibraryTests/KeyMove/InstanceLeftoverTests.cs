using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// An in-place key of a registered cache that no scan of the move can select may stay on the source up to a cap. Any other key keeps its class.
public sealed class InstanceLeftoverTests
{
    private const string AppPrefix = "app:";
    private const long Budget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_in_place_key_outside_the_data_affix_is_a_leftover_and_no_foreign_key()
    {
        var inventory = await ReadAsync(Keys(("rows:1", "string")));

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.PerCache.Should().Equal(new Dictionary<string, long> { ["rows"] = 1 });
        inventory.InPlaceLeftovers.InvalidKeys.Should().BeEmpty("a key outside the data affix was a foreign key before the class existed");
        inventory.ForeignSourceKeys.Should().BeEmpty();
        inventory.Invalid.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.InPlaceLeftover).Should().Be(1);
        inventory.Movable.Should().Be(0);
    }

    [Fact]
    public async Task An_in_place_key_under_the_data_affix_is_a_leftover_and_no_invalid_key()
    {
        var inventory = await ReadAsync(Keys(("lib:rows:1", "hash")));

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.InvalidKeys.Should().HaveCount(1, "a key under the data affix was an invalid key before the class existed");
        inventory.Invalid.Should().Be(0);
        inventory.ForeignSourceKeys.Should().BeEmpty();
    }

    [Fact]
    public async Task The_fold_back_reads_the_leftovers_as_the_inventory_counted_them_before_the_class_existed()
    {
        var inventory = await ReadAsync(Keys(("rows:1", "string"), ("lib:rows:2", "string"), ("lib:rows:3", "string")));

        var before = inventory.WithLeftoversAsBefore();

        before.Invalid.Should().Be(2);
        before.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:rows:1"u8));
        inventory.InPlaceLeftovers.Digest.Should().NotBe(before.ForeignSourceKeyListingSha256, "the leftover digest covers all three keys");
    }

    [Theory]
    [InlineData("shared:1", "string", "matches a final-format scan pattern")]
    [InlineData("rows:claimed", "string", "a cache claims it")]
    [InlineData("other:1", "string", "no in-place pattern matches it")]
    [InlineData("rows:mod", "ReJSON-RL", "a module type is no native type")]
    public async Task A_key_that_fails_the_safety_test_stays_a_foreign_key(string logical, string type, string because)
    {
        var inventory = await ReadAsync(Keys((logical, type)));

        inventory.InPlaceLeftovers.Count.Should().Be(0, because);
        inventory.ForeignSourceKeys.Should().HaveCount(1, because);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.InPlaceLeftover).Should().Be(0);
    }

    [Fact]
    public async Task A_lock_name_is_no_leftover_and_a_module_typed_key_under_the_affix_stays_invalid()
    {
        var inventory = await ReadAsync(Keys(("rows:lock:1", "string"), ("lib:rows:mod", "ReJSON-RL"), ("lib:fin:1", "string")));

        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.Lock).Should().Be(1);
        inventory.Invalid.Should().Be(1);
        inventory.Movable.Should().Be(1, "a final-format key stays data");
    }

    [Fact]
    public async Task The_destination_tolerates_no_leftover_and_stays_strict()
    {
        var inventory = await ReadAsync(Keys(("rows:1", "string"), ("lib:rows:2", "string")), RecordSide.Dst);

        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
        inventory.Invalid.Should().Be(1);
    }

    [Fact]
    public async Task A_registration_with_no_leftover_patterns_classifies_as_before()
    {
        var registration = Registration() with { InPlaceLeftoverPatterns = null };

        var inventory = await ReadAsync(Keys(("rows:1", "string"), ("lib:rows:2", "string")), registration: registration);

        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
        inventory.UnclaimedLeftovers.Count.Should().Be(1, "a key under the data affix that no cache claims is an unclaimed leftover, which the gate tolerates only under its own caps");
        inventory.WithLeftoversAsBefore().Invalid.Should().Be(1, "with both caps at zero it counts as invalid, as it always did");
    }

    [Fact]
    public async Task A_pinned_name_is_no_leftover()
    {
        var registration = Registration() with { PinnedPatterns = ["rows:*"] };

        var inventory = await ReadAsync(Keys(("rows:1", "string")), registration: registration);

        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().HaveCount(1);
    }

    [Fact]
    public async Task The_inventory_lists_its_leftovers_sorted_and_distinct_as_hex_physical_names()
    {
        var inventory = await ReadAsync(Keys(("rows:2", "string"), ("rows:1", "string")));

        inventory.InPlaceLeftovers.Keys.Should().Equal(Convert.ToHexString("app:rows:1"u8), Convert.ToHexString("app:rows:2"u8));
    }

    [Theory]
    [InlineData("string", -1L, true)]
    [InlineData("hash", -1L, true)]
    [InlineData("string", 60_000L, false)]
    [InlineData("hash", 0L, false)]
    public async Task A_leftover_with_no_expiry_is_counted_apart_from_one_with_an_expiry(string type, long lifetime, bool noTtl)
    {
        var primary = Keys(("rows:1", type));
        primary.RemainingLifetimes[AppPrefix + "rows:1"] = lifetime;

        var inventory = await ReadAsync(primary);

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.NoTtl.Should().Be(noTtl ? 1 : 0, "a hash with field expiries and no key expiry reads -1 as well");
        inventory.InPlaceLeftovers.NoTtlKeys.Should().Equal(noTtl ? inventory.InPlaceLeftovers.Keys : []);
    }

    [Fact]
    public async Task A_leftover_that_is_gone_when_its_expiry_is_read_is_skipped_like_any_vanished_key()
    {
        var primary = Keys(("rows:1", "string"), ("rows:2", "string"));
        primary.RemainingLifetimes[AppPrefix + "rows:1"] = -2;

        var inventory = await ReadAsync(primary);

        inventory.InPlaceLeftovers.Keys.Should().Equal(Convert.ToHexString("app:rows:2"u8));
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.InPlaceLeftover).Should().Be(1);
    }

    [Fact]
    public async Task A_key_the_cache_does_not_claim_in_place_stays_a_foreign_key_though_its_pattern_matches()
    {
        var registration = Registration() with
        {
            InPlaceLeftoverPatterns = [new InPlaceLeftoverPattern("rows", "rows:*", key => key.EndsWith(":1", StringComparison.Ordinal))],
        };

        var inventory = await ReadAsync(Keys(("rows:1", "string"), ("rows:2", "string")), registration: registration);

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:rows:2"u8));
    }

    [Fact]
    public void A_cache_takes_a_key_in_place_by_its_key_map_and_ownership_and_a_map_that_throws_fails_the_question()
    {
        var cache = RegisteredTraitsTests.Cache("rows") with { OwnsInPlace = key => !key.EndsWith(":no", StringComparison.Ordinal) };
        var patterns = InstanceMoveHost.InPlaceLeftoverPatternsOf([cache], ["g1"]);

        patterns.Single().Claims!($"l:rows:1").Should().BeTrue();
        patterns.Single().Claims!("l:rows:no").Should().BeFalse("its ownership predicate refuses it");
        patterns.Single().Claims!("l:other:1").Should().BeFalse("its key map does not read it");
        InstanceMoveHost.InPlaceLeftoverPatternsOf([cache with { ParseInPlace = _ => throw new InvalidOperationException("no") }], ["g1"]).Single().Claims!.Invoking(claims => claims("l:rows:1")).Should().Throw<InvalidOperationException>("the registration asks once and takes a failure as a claim it cannot rule out");
    }

    [Fact]
    public void A_leftover_listing_is_distinct_and_budgeted_and_counts_what_outgrows_the_budget_without_failing()
    {
        var listing = new InstanceLeftoverListing(128 + (4 * "app:rows:1".Length));
        listing.Add("app:rows:1", "rows", wasInvalid: false);
        listing.Add("app:rows:1", "rows", wasInvalid: false);
        listing.Add("app:rows:2", "rows", wasInvalid: true);
        listing.Add("app:rows:2", "rows", wasInvalid: true, noTtl: true);
        listing.Add("app:rows:3", "other", wasInvalid: false);

        var leftovers = listing.ToLeftovers();

        leftovers.Keys.Should().Equal(Convert.ToHexString("app:rows:1"u8));
        leftovers.Unlisted.Should().Be(2, "a key past the budget is counted once, by the hash of its name, and its name is dropped");
        leftovers.Count.Should().Be(3);
        leftovers.PerCache.Should().Equal(new Dictionary<string, long> { ["rows"] = 2, ["other"] = 1 });
        leftovers.NoTtl.Should().Be(1, "the unlisted key was seen without an expiry once");
    }

    [Fact]
    public void A_key_seen_twice_counts_as_without_an_expiry_when_any_read_found_it_so()
    {
        var listing = new InstanceLeftoverListing(Budget);
        listing.Add("app:rows:1", "rows", wasInvalid: false, noTtl: false);
        listing.Add("app:rows:1", "rows", wasInvalid: false, noTtl: true);
        listing.Add("app:rows:2", "rows", wasInvalid: false, noTtl: true);
        listing.Add("app:rows:2", "rows", wasInvalid: false, noTtl: false);

        var leftovers = listing.ToLeftovers();

        leftovers.Count.Should().Be(2);
        leftovers.NoTtlKeys.Should().Equal(leftovers.Keys, "the later read of the first key and the earlier read of the second both found no expiry");
    }

    [Fact]
    public async Task A_listing_budget_of_zero_still_reads_a_leftover_and_never_fails_on_it()
    {
        var reader = ReaderOf(Keys(("rows:1", "string"), ("rows:2", "hash")));

        var inventory = await reader.ReadAsync(0, Ct);

        inventory.InPlaceLeftovers.Count.Should().Be(2);
        inventory.ForeignSourceKeys.Should().BeEmpty();
    }

    [Fact]
    public async Task A_leftover_a_page_lists_twice_is_one_leftover_and_a_read_without_an_expiry_decides()
    {
        var primary = Keys(("rows:1", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "rows:1");
        primary.RemainingLifetimeSequences[AppPrefix + "rows:1"] = new Queue<long>([60_000, -1]);

        var inventory = await ReadAsync(primary);

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.NoTtl.Should().Be(1);
    }

    [Fact]
    public async Task A_leftover_that_is_gone_in_one_of_two_reads_stays_listed_with_the_other_read()
    {
        var primary = Keys(("rows:1", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "rows:1");
        primary.RemainingLifetimeSequences[AppPrefix + "rows:1"] = new Queue<long>([-2, 60_000]);

        var inventory = await ReadAsync(primary);

        inventory.InPlaceLeftovers.Count.Should().Be(1);
        inventory.InPlaceLeftovers.NoTtl.Should().Be(0);
    }

    [Fact]
    public async Task The_distinct_movable_count_counts_a_key_a_scan_repeats_once_and_only_when_asked()
    {
        var primary = Keys(("lib:fin:1", "string"), ("lib:fin:2", "string"));
        primary.RepeatedInScan.Add(AppPrefix + "lib:fin:1");
        var reader = ReaderOf(primary);

        var plain = await reader.ReadAsync(Budget, Ct);
        var distinct = await reader.ReadDistinctAsync(Budget, Ct);

        plain.Movable.Should().Be(3, "the page lists the first key twice");
        plain.DistinctMovable.Should().BeNull();
        plain.CapBase.Should().Be(3);
        distinct.Movable.Should().Be(3);
        distinct.DistinctMovable.Should().Be(2);
        distinct.CapBase.Should().Be(2);
    }

    [Fact]
    public async Task With_no_cap_a_leftover_is_the_foreign_or_invalid_key_it_was_before_and_nothing_is_listed_apart()
    {
        var reader = ReaderOf(Keys(("rows:1", "string"), ("lib:rows:2", "hash")));

        var inventory = await reader.ReadAsBeforeAsync(Budget, Ct);

        inventory.InPlaceLeftovers.Count.Should().Be(0);
        inventory.ForeignSourceKeys.Should().Equal(Convert.ToHexString("app:rows:1"u8));
        inventory.Invalid.Should().Be(1);
        inventory.Classes.GetValueOrDefault(InstanceKeyClass.InPlaceLeftover).Should().Be(0);
    }

    [Fact]
    public async Task With_no_cap_the_configured_foreign_budget_alone_decides_whether_a_leftover_overflows_and_a_larger_listing_of_them_cannot_do_so()
    {
        var reader = ReaderOf(Keys(("rows:1", "string"), ("rows:2", "string")));
        var one = InstanceForeignSourceKeyListing.EntryBytes("app:rows:1".Length);

        var fits = await reader.ReadAsBeforeAsync(2 * one, Ct);
        var overflow = () => reader.ReadAsBeforeAsync(2 * one - 1, Ct);

        fits.ForeignSourceKeys.Should().HaveCount(2, "the keys that fit the configured budget are foreign keys an approval can name");
        (await overflow.Should().ThrowAsync<InstanceForeignSourceKeyListingLimitException>()).Which.Message.Should().Contain($"limit_bytes={(2 * one) - 1}");
    }

    [Fact]
    public void The_smallest_names_are_kept_apart_from_the_listing_whatever_order_the_scan_met_them_in()
    {
        var names = Enumerable.Range(1, 30).Select(number => $"app:rows:{number:D2}").Reverse().ToArray();
        var listing = new InstanceLeftoverListing(InstanceForeignSourceKeyListing.EntryBytes(names[0].Length) * 3, sampleNames: true);
        foreach (var name in names)
        {
            listing.Add(name, "rows", wasInvalid: false);
            listing.Add(name, "rows", wasInvalid: false);
        }

        var leftovers = listing.ToLeftovers();

        leftovers.Count.Should().Be(30);
        leftovers.Unlisted.Should().Be(27, "only the first three keys fit the budget");
        leftovers.Smallest.Should().Equal(Enumerable.Range(1, InstanceLeftoverListing.SmallestKept).Select(number => Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes($"app:rows:{number:D2}"))));
        InstanceLeftoverReport.Of(new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []) { InPlaceLeftovers = leftovers }, 100, atClose: false, InstanceLeftoverListing.SmallestKept)
            .Names.Should().Equal(Enumerable.Range(1, 20).Select(number => $"app:rows:{number:D2}"));
    }

    [Fact]
    public void No_names_are_kept_apart_from_the_listing_unless_the_report_asks_for_them()
    {
        var listing = new InstanceLeftoverListing(InstanceForeignSourceKeyListing.EntryBytes(10) * 2);
        for (var number = 0; number < 50; number++)
        {
            listing.Add($"app:rows:{number:D2}", "rows", wasInvalid: false);
        }

        var leftovers = listing.ToLeftovers();

        leftovers.Count.Should().Be(50);
        leftovers.Smallest.Should().BeNull("a read that is not asked for names holds none outside the listing budget");
        leftovers.NamesSkipped.Should().BeFalse();
    }

    [Fact]
    public void A_name_too_long_to_sample_is_skipped_and_the_report_says_so()
    {
        var listing = new InstanceLeftoverListing(1, sampleNames: true);
        var huge = "app:rows:" + new string('x', InstanceLeftoverListing.MaxSampledNameBytes);
        listing.Add("app:rows:1", "rows", wasInvalid: false);
        listing.Add(huge, "rows", wasInvalid: false);

        var leftovers = listing.ToLeftovers();
        var report = InstanceLeftoverReport.Of(new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []) { InPlaceLeftovers = leftovers }, 100, atClose: false, InstanceLeftoverListing.SmallestKept);

        leftovers.Count.Should().Be(2);
        leftovers.Smallest.Should().Equal(Convert.ToHexString("app:rows:1"u8));
        leftovers.NamesSkipped.Should().BeTrue();
        report.Names.Should().Equal("app:rows:1");
        report.NamesSkipped.Should().BeTrue();
        report.AlertFor(gatePassed: true, bound: true)!.Detail.Should().Contain("names_skipped=true");
    }

    [Fact]
    public void The_start_read_samples_names_only_when_it_is_asked_for_them_and_the_two_reads_do_not_share_a_cache_entry()
    {
        new GateInventoryRead(true).Shape.Should().NotBe(new GateInventoryRead(true, NameSamples: true).Shape);
        new GateInventoryRead(true).NameSamples.Should().BeFalse();
    }

    [Fact]
    public void A_key_the_drain_meets_a_throwing_map_of_another_set_of_the_group_on_is_unreadable_even_when_that_set_does_not_match_it()
    {
        var first = RegisteredTraitsTests.Cache("first") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "first:*",
            StandardPattern = "shared:*",
            ParseInPlace = key => key == "shared:k" ? throw new InvalidOperationException("no") : null,
        };
        var second = RegisteredTraitsTests.Cache("second") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "shared:*",
            StandardPattern = "second:*",
            ParseInPlace = key => key == "shared:k" ? "k" : null,
        };

        InstanceKeyRegistration.UnreadableBySet([first, second], "shared:k").Should().BeTrue("the drain asks the first set's old side map before the owner's, and it throws");
        InstanceKeyRegistration.UnreadableBySet([second, first], "shared:k").Should().BeFalse("the owner comes first, so the drain stops there");
        InstanceKeyRegistration.UnreadableBySet([first, second with { Group = "other" }], "shared:k").Should().BeFalse("the drain of another group never reads the key's map of this one");
    }

    [Fact]    public void The_leftover_digest_is_the_digest_of_the_sorted_distinct_listing()
    {
        var leftovers = new InstanceLeftovers(["BB", "AA"], [], new Dictionary<string, long>());

        leftovers.Digest.Should().Be(InstanceInventory.HashForeignSourceKeyListing(["AA", "BB"]));
        InstanceLeftovers.None.Digest.Should().Be(InstanceInventory.HashForeignSourceKeyListing([]));
    }

    [Fact]
    public void A_set_is_unreadable_only_for_a_key_its_own_pattern_matches_and_its_map_throws_on()
    {
        var set = ThrowingSet();

        InstanceKeyRegistration.UnreadableBySet([set], "queue:boom").Should().BeTrue();
        InstanceKeyRegistration.UnreadableBySet([set], "queue:ok").Should().BeFalse();
        InstanceKeyRegistration.UnreadableBySet([set], "other:boom").Should().BeFalse("the pattern does not match");
        InstanceKeyRegistration.UnreadableBySet([set with { Kind = KeyMoveKind.String }], "queue:boom").Should().BeFalse("only a set is read by the drain");
        InstanceKeyRegistration.UnreadableBySet([set with { OwnsInPlace = _ => throw new InvalidOperationException("no") }], "queue:ok").Should().BeTrue("a predicate that throws is no proof either");
        InstanceKeyRegistration.UnreadableBySet([], "queue:boom").Should().BeFalse();
    }

    [Fact]
    public void A_set_is_asked_only_for_the_key_map_the_drain_of_the_scanned_side_reads()
    {
        var overlapping = RegisteredTraitsTests.Cache("queue") with
        {
            Kind = KeyMoveKind.Set,
            InPlacePattern = "queue:*",
            StandardPattern = "queue:*",
            ParseInPlace = key => key == "queue:src" ? "src" : null,
            ParseStandard = key => key == "queue:src" ? throw new InvalidOperationException("no") : null,
        };

        InstanceKeyRegistration.UnreadableBySet([overlapping], "queue:src").Should().BeFalse("the source drain reads the old side's map, which reads the key");
        InstanceKeyRegistration.UnreadableBySet([overlapping], "queue:src", destination: true).Should().BeTrue("the destination drain reads the new side's map, which throws on it");
    }
    [Fact]
    public void The_host_offers_the_in_place_patterns_of_the_moved_string_and_hash_caches_only()
    {
        var rows = RegisteredTraitsTests.Cache("rows");
        var other = RegisteredTraitsTests.Cache("other", group: "g2");
        var set = RegisteredTraitsTests.Cache("queue") with { Kind = KeyMoveKind.Set };

        var patterns = InstanceMoveHost.InPlaceLeftoverPatternsOf([rows, other, set], ["g1"]);

        patterns.Select(pattern => (pattern.Cache, pattern.Pattern)).Should().Equal(("rows", rows.InPlacePattern));
    }

    [Fact]
    public void The_gauges_report_the_leftover_count_and_cap_per_group_until_the_leader_stops_leading_it()
    {
        const string group = "leftover-gauge-group";
        using var reader = new ProgressReader("group", group);

        KeyMoveTelemetry.RecordLeftovers(group, 7, 10);
        var observed = reader.Observe();
        KeyMoveTelemetry.ForgetLeader(group);
        var forgotten = reader.Observe();

        observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverKeysInstrument).Select(m => (m.Value, m.Tags["kind"])).Should().Equal((7d, "in_place"));
        observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverCapInstrument).Select(m => (m.Value, m.Tags["kind"])).Should().Equal((10d, "in_place"));
        forgotten.Where(m => m.Name is KeyMoveTelemetry.LeftoverKeysInstrument or KeyMoveTelemetry.LeftoverCapInstrument).Should().BeEmpty();
    }

    private static KeyMoveCache ThrowingSet() => RegisteredTraitsTests.Cache("queue") with
    {
        Kind = KeyMoveKind.Set,
        InPlacePattern = "queue:*",
        StandardPattern = "n:queue:*",
        ParseInPlace = key => key == "queue:boom" ? throw new InvalidOperationException("no") : key == "queue:ok" ? "ok" : null,
    };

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

    // One cache, rows, whose in-place keys lie outside the data affix, under it, and where a final-format pattern also reaches.
    private static InstanceKeyRegistration Registration() => new(
        (key, type) => key.StartsWith("lib:fin:", StringComparison.Ordinal) && KeyInventory.KindOf(type) is not null ? "rows" : null,
        LockPatterns: ["rows:lock:*"],
        CacheClaims: (key, _) => key.StartsWith("lib:fin:", StringComparison.Ordinal) || key == "rows:claimed",
        CacheScanPatterns: ["lib:fin:*", "shared:*"],
        FinalScanPatterns: ["lib:fin:*", "shared:*"],
        InPlaceLeftoverPatterns: [new InPlaceLeftoverPattern("rows", "rows:*"), new InPlaceLeftoverPattern("rows", "lib:rows:*"), new InPlaceLeftoverPattern("rows", "shared:*")]);

    private static Task<InstanceInventory> ReadAsync(ScriptedPrimary primary, RecordSide role = RecordSide.Src, InstanceKeyRegistration? registration = null) =>
        ReaderOf(primary, role, registration).ReadAsync(Budget, Ct);

    private static InstanceInventoryReader ReaderOf(ScriptedPrimary primary, RecordSide role = RecordSide.Src, InstanceKeyRegistration? registration = null)
    {
        var raw = Substitute.For<IDatabase>();
        raw.Database.Returns(0);
        var side = InstanceInventoryScopeTests.SideOf(role, AppPrefix, raw);
        var time = new ManualTimeProvider();
        var scanner = new MasterScanner(() => [primary.Server], new ScriptedTopology(primary), 0, string.Empty, time, TimeSpan.Zero, attempts: 1);
        return new InstanceInventoryReader(scanner, side, raw, registration ?? Registration(), time, dependencyServers: () => []);
    }
}
