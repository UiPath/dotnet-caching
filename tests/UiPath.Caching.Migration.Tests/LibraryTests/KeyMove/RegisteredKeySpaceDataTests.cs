using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The registered key map under the scans: the pattern starts with the connector prefix, the prefix is stripped before the key map and the predicate run, and only managed caches' keys are purged and counted.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class RegisteredKeySpaceDataTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData("")]
    [InlineData("app:")]
    public async Task The_purge_and_the_inventory_follow_the_key_map_under_a_connector_prefix(string prefix)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true, prefix: prefix);
        await Run(kit, prefix);
    }

    [Fact]
    public async Task The_same_holds_on_the_cluster_under_a_prefix()
    {
        await using var kit = await StateKit.ClusterAsync(true, prefix: "app:");
        await Run(kit, "app:");
    }

    [Fact]
    public async Task Overlapping_scan_patterns_count_a_key_once()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var wide = Cache(tag, "a", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:a:", StringComparison.Ordinal) };
        var narrow = Cache(tag, "b", kit.Group);
        var (data, _, made) = await Prepare(kit, new RegisteredKeySpace([wide, narrow], tag + ":n:"), [$"{tag}:n:a:k1", $"{tag}:n:b:k2", $"{tag}:n:b:k3"]);
        try
        {
            (await data.InspectStandardAsync(kit.Group, CancellationToken.None)).Owned.Should().Be(3, "the b keys match both patterns and are counted once");
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_key_two_caches_own_is_refused_by_the_purge_and_counted_by_the_inventory_and_alerted_and_never_dropped()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var both = $"{tag}:n:x:shared";
        var a = Cache(tag, "a", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:a:", StringComparison.Ordinal) || k == both };
        var b = Cache(tag, "b", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:b:", StringComparison.Ordinal) || k == both };
        var alerts = new List<KeyMoveAlert>();
        var (data, inventory, made) = await Prepare(kit, new RegisteredKeySpace([a, b], tag + ":n:"), [$"{tag}:n:a:k1", $"{tag}:n:b:k2", both], alerts.Add);
        try
        {
            (await data.InspectStandardAsync(kit.Group, CancellationToken.None)).Owned.Should().Be(3, "the shared key counts as present");
            var found = (await inventory.RunAsync(kit.Group, CancellationToken.None))!;
            found.Ambiguous.Should().Be(0, "the inventory scans the in-place side, where the key does not exist");
            var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            var act = () => data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), CancellationToken.None);

            await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*shared*a and b*");

            (await kit.Db.KeyExistsAsync(both)).Should().BeTrue("the shared key is left in place");
            (await kit.Db.KeyExistsAsync($"{tag}:n:a:k1")).Should().BeFalse("the others are purged");
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership" && x.Detail == $"{both}: a,b" && x.Group == kit.Group);
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_key_two_caches_own_blocks_an_inventory_for_tolerance_since_no_purge_can_remove_it_but_not_a_counting_one()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var both = $"{tag}:n:x:shared";
        var a = Cache(tag, "a", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:a:", StringComparison.Ordinal) || k == both };
        var b = Cache(tag, "b", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:b:", StringComparison.Ordinal) || k == both };
        var (data, _, made) = await Prepare(kit, new RegisteredKeySpace([a, b], tag + ":n:"), [$"{tag}:n:a:k1", both], null);
        try
        {
            var tolerant = await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: true);
            var counting = await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: false);

            tolerant.Blocked.Should().BeTrue();
            counting.Blocked.Should().BeFalse("a start that tolerates nothing refuses on the count, as it always did");
            tolerant.Owned.Should().Be(2);
            counting.Owned.Should().Be(2);
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_standard_key_another_cache_reads_as_its_in_place_key_blocks_an_inventory_for_tolerance_since_the_purge_would_delete_its_live_value()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var live = $"{tag}:n:x:live";
        var a = Cache(tag, "a", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k.StartsWith($"{tag}:n:a:", StringComparison.Ordinal) || k == live };
        var b = Cache(tag, "b", kit.Group) with { OwnsInPlace = k => k == live };
        var alerts = new List<KeyMoveAlert>();
        var (data, _, made) = await Prepare(kit, new RegisteredKeySpace([a, b], tag + ":n:"), [$"{tag}:n:a:k1", live], alerts.Add);
        try
        {
            var tolerant = await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: true);
            var counting = await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: false);

            tolerant.Blocked.Should().BeTrue("the key is also an in-place key of b");
            tolerant.Owned.Should().Be(2);
            counting.Blocked.Should().BeFalse("a start that tolerates nothing refuses on the count, as it always did");
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership" && x.Detail == $"{live}: a,b");
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_cache_whose_in_place_keys_sit_inside_its_standard_pattern_blocks_the_live_key_that_is_also_a_standard_key_of_its_own()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var live = $"{tag}:n:old:x";
        var space = new RegisteredKeySpace([Overlapping(tag, "a", kit.Group)], tag + ":n:");
        var alerts = new List<KeyMoveAlert>();
        var (data, _, made) = await Prepare(kit, space, [live, $"{tag}:n:other:y"], alerts.Add);
        try
        {
            space.InPlaceOwnersOf(live, ["a"]).Should().Equal("a");
            space.InPlaceOwnersOf($"{tag}:n:other:y", ["a"]).Should().BeEmpty("its in-place map does not read this key");

            var tolerant = await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: true);

            tolerant.Blocked.Should().BeTrue("the key is the live in-place key of x as well as the standard key of caller key old:x");
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership" && x.Detail == $"{live}: a,a");
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_name_a_registered_set_claims_on_either_side_blocks_a_standard_key_of_a_string_cache()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var live = $"{tag}:n:s:members";
        var a = Cache(tag, "a", kit.Group) with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k == live };
        var set = Cache(tag, "s", kit.Group) with { Kind = KeyMoveKind.Set };
        var space = new RegisteredKeySpace([a], tag + ":n:", sets: [set]);
        var (data, _, made) = await Prepare(kit, space, [live], null);
        try
        {
            space.InPlaceOwnersOf(live, ["a"]).Should().Equal("s");
            space.InPlaceOwnersOf($"{tag}:l:s:members", []).Should().Equal("s");
            space.InPlaceOwnersOf($"{tag}:n:a:fine", ["a"]).Should().BeEmpty();

            (await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: true)).Blocked.Should().BeTrue();
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public void A_cache_that_claims_a_key_in_place_is_named_unless_it_owns_the_key_on_the_standard_side()
    {
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var live = $"{tag}:n:x:live";
        var a = Cache(tag, "a", "g") with { StandardPattern = $"{tag}:n:*", OwnsStandard = k => k == live, OwnsInPlace = k => k == live };
        var b = Cache(tag, "b", "g") with { OwnsInPlace = k => k == live };
        var c = Cache(tag, "c", "g") with { OwnsInPlace = k => k == "other" };
        var space = new RegisteredKeySpace([a, b, c], tag + ":n:");

        space.InPlaceOwnersOf(live, ["a"]).Should().Equal("b");
        space.InPlaceOwnersOf(live, []).Should().Equal("a", "b");
        space.InPlaceOwnersOf($"{tag}:n:x:none", ["a"]).Should().BeEmpty();
    }

    [Fact]
    public async Task A_live_in_place_key_of_a_cache_without_a_predicate_inside_another_caches_standard_pattern_blocks_the_inventory_and_is_left_by_the_purge()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var live = $"{tag}:n:a:old:x";
        var plain = $"{tag}:n:a:k1";
        var space = new RegisteredKeySpace([Cache(tag, "a", kit.Group), Inside(tag, "b", kit.Group, $"{tag}:n:a:old:")], tag + ":n:");
        var alerts = new List<KeyMoveAlert>();
        var (data, _, made) = await Prepare(kit, space, [live, plain], alerts.Add);
        try
        {
            space.InPlaceOwnersOf(live, ["a"]).Should().Equal(["b"], "b reads and writes this very key in place, though it sits under the library prefix and b has no predicate");
            space.InPlaceOwnersOf(plain, ["a"]).Should().BeEmpty();

            (await data.InspectStandardAsync(kit.Group, CancellationToken.None, forTolerance: true)).Blocked.Should().BeTrue("the purge would delete the live value of b");

            var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            var act = () => data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null, Revalidate: new PurgeRules(RequireExpiry: false, MaxKeys: 5)), CancellationToken.None);

            await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*claimed as live data by b*");
            (await kit.Db.KeyExistsAsync(live)).Should().BeTrue();
            (await kit.Db.KeyExistsAsync(plain)).Should().BeFalse("a key no cache claims in place is deleted");
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public void A_key_another_version_of_the_cache_wrote_in_place_is_claimed_as_the_one_of_its_own_version_is()
    {
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var head = $"{tag}:n:old:";
        string? Versioned(string key, bool version) => Strip(key, head) is { Length: > 3 } rest && rest[2] == ':' ? (version ? rest[..2] : rest[3..]) : null;
        var a = Overlapping(tag, "a", "g") with
        {
            FormatInPlace = k => $"{head}v2:{k}",
            ParseInPlace = k => Versioned(k, version: false),
            InPlaceKeyOf = (caller, version) => $"{head}{version}:{caller}",
            InPlaceVersionOf = k => Versioned(k, version: true),
        };
        var space = new RegisteredKeySpace([a], tag + ":n:");

        space.InPlaceOwnersOf($"{head}v2:x", ["a"]).Should().Equal("a");
        space.InPlaceOwnersOf($"{head}v1:x", ["a"]).Should().Equal(["a"], "a node of version 2 still finds the live key a node of version 1 wrote");
        space.InPlaceOwnersOf($"{tag}:n:other:y", ["a"]).Should().BeEmpty("no version of the in-place map gives this key");
    }

    [Fact]
    public void A_cache_whose_in_place_map_gives_every_key_back_claims_only_the_keys_inside_its_in_place_pattern()
    {
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var same = Cache(tag, "c", "g") with { FormatInPlace = k => k, ParseInPlace = k => k };
        var space = new RegisteredKeySpace([Cache(tag, "a", "g"), same], tag + ":n:");

        space.InPlaceOwnersOf($"{tag}:n:a:k1", ["a"]).Should().BeEmpty("the key is outside the in-place pattern of c, which its router never writes");
        space.InPlaceOwnersOf($"{tag}:l:c:k1", []).Should().Equal("c");
    }

    [Fact]
    public void A_cache_whose_in_place_map_fails_on_a_key_inside_its_in_place_pattern_claims_it()
    {
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var head = $"{tag}:n:a:old:";
        var failing = Inside(tag, "b", "g", head) with { ParseInPlace = k => k.EndsWith(":bad", StringComparison.Ordinal) ? throw new FormatException("unreadable") : Strip(k, head) };
        var space = new RegisteredKeySpace([Cache(tag, "a", "g"), failing], tag + ":n:");

        space.InPlaceOwnersOf($"{head}bad", ["a"]).Should().Equal(["b"], "what the map cannot read may be live data of b");
        space.InPlaceOwnersOf($"{tag}:n:a:k:bad", ["a"]).Should().BeEmpty("the map is not asked about a key outside its pattern");
    }

    [Fact]
    public async Task The_inventory_counts_an_ambiguous_key_for_every_claiming_cache_and_gives_no_drain_evidence()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var both = $"{tag}:l:x:shared";
        var a = Cache(tag, "a", kit.Group) with { InPlacePattern = $"{tag}:l:*", OwnsInPlace = k => k.StartsWith($"{tag}:l:a:", StringComparison.Ordinal) || k == both };
        var b = Cache(tag, "b", kit.Group) with { InPlacePattern = $"{tag}:l:*", OwnsInPlace = k => k.StartsWith($"{tag}:l:b:", StringComparison.Ordinal) || k == both };
        var alerts = new List<KeyMoveAlert>();
        var (_, inventory, made) = await Prepare(kit, new RegisteredKeySpace([a, b], tag + ":n:"), [$"{tag}:l:a:k1", both], alerts.Add);
        try
        {
            var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
            state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;

            var found = (await inventory.RunAsync(kit.Group, CancellationToken.None))!;

            found.Ambiguous.Should().Be(1);
            found.Residue.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 2, ["b"] = 1 });
            found.Movable.Should().Be(1, "only the unambiguous key can move");
            (await new InventoryMoverStatus(inventory, kit.Time, (_, _, _) => Task.FromResult(true)).DrainAsync(kit.Group, state, CancellationToken.None)).Should().BeNull();
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership");
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_key_an_unmanaged_cache_also_claims_is_ambiguous_for_the_purge_and_the_inventory()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var standardShared = $"{tag}:n:x:shared";
        var inPlaceShared = $"{tag}:l:x:shared";
        KeyMoveCache Claimant(string name) => Cache(tag, name, kit.Group) with
        {
            StandardPattern = $"{tag}:n:*",
            InPlacePattern = $"{tag}:l:*",
            OwnsStandard = k => k.StartsWith($"{tag}:n:{name}:", StringComparison.Ordinal) || k == standardShared,
            OwnsInPlace = k => k.StartsWith($"{tag}:l:{name}:", StringComparison.Ordinal) || k == inPlaceShared,
        };
        var alerts = new List<KeyMoveAlert>();

        // Cache c is registered but not in the state's managed set (a and b).
        var (data, inventory, made) = await Prepare(kit, new RegisteredKeySpace([Claimant("a"), Claimant("c")], tag + ":n:"), [$"{tag}:n:a:k1", standardShared, inPlaceShared, $"{tag}:n:c:only-unmanaged"], alerts.Add);
        try
        {
            (await data.InspectStandardAsync(kit.Group, CancellationToken.None)).Owned.Should().Be(2, "a's own key and the shared one; c's own key is not ours");
            var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            var act = () => data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), CancellationToken.None);

            await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*shared*a and c*");

            (await kit.Db.KeyExistsAsync(standardShared)).Should().BeTrue("a key the unmanaged cache also claims is left in place");
            (await kit.Db.KeyExistsAsync($"{tag}:n:c:only-unmanaged")).Should().BeTrue("an unmanaged cache's own key is never touched");
            (await kit.Db.KeyExistsAsync($"{tag}:n:a:k1")).Should().BeFalse();
            var found = (await inventory.RunAsync(kit.Group, CancellationToken.None))!;
            found.Ambiguous.Should().Be(1);
            found.Residue.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 1, ["b"] = 0 }, "the managed claimant carries the ambiguous key; c is not a managed cache");
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership" && x.Detail.EndsWith("a,c", StringComparison.Ordinal));
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    [Fact]
    public async Task A_broad_cache_cannot_purge_or_count_the_keys_of_a_cache_of_another_group()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var broad = Cache(tag, "a", kit.Group) with
        {
            StandardPattern = $"{tag}:n:*",
            InPlacePattern = $"{tag}:l:*",
            OwnsStandard = k => k.StartsWith($"{tag}:n:", StringComparison.Ordinal),
            OwnsInPlace = k => k.StartsWith($"{tag}:l:", StringComparison.Ordinal),
        };
        var foreign = Cache(tag, "other-b", "another-group");
        var own = $"{tag}:n:a:k1";
        var theirs = $"{tag}:n:other-b:k2";
        var theirsInPlace = $"{tag}:l:other-b:k3";
        var alerts = new List<KeyMoveAlert>();
        var (data, inventory, made) = await Prepare(kit, new RegisteredKeySpace([broad, foreign], tag + ":n:"), [own, theirs, theirsInPlace, $"{tag}:l:a:k4"], alerts.Add);
        try
        {
            (await data.InspectStandardAsync(kit.Group, CancellationToken.None)).Owned.Should().Be(2, "a's key and the one the other group's cache also owns");
            var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            var act = () => data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), CancellationToken.None);

            await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*other-b*");

            (await kit.Db.KeyExistsAsync(theirs)).Should().BeTrue("another group's key is never deleted");
            (await kit.Db.KeyExistsAsync(own)).Should().BeFalse();
            await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
            state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
            var found = (await inventory.RunAsync(kit.Group, CancellationToken.None))!;
            found.Ambiguous.Should().Be(1);
            found.Residue["a"].Should().Be(2);
            alerts.Should().Contain(x => x.Code == "ambiguous_ownership" && x.Detail.Contains("other-b", StringComparison.Ordinal));
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    private static async Task<(GroupDataOps Data, KeyInventory Inventory, List<string> Made)> Prepare(StateKit kit, RegisteredKeySpace space, string[] keys, Action<KeyMoveAlert>? alert = null)
    {
        var init = await kit.InitAsync("a", "b");
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), kit.Topology, 0, string.Empty, kit.Time, TimeSpan.Zero);
        var scripts = new MoveScripts(kit.ControlDb, true, kit.Mux.GetServers().Min(s => s.Version)!);
        foreach (var key in keys)
        {
            await kit.Db.StringSetAsync(key, "v");
        }

        return (new GroupDataOps(scanner, space, kit.Store, kit.Scripts, scripts, kit.Names, alert: alert, ledger: new PurgeLedger(kit.Topology, kit.Names, kit.Options, kit.Time)),new KeyInventory(scanner, space, kit.Store, kit.Db, string.Empty, kit.Time, alert), [.. keys]);
    }

    private static async Task Run(StateKit kit, string prefix)
    {
        var tag = "km-registered" + Guid.NewGuid().ToString("N")[..10];
        var space = new RegisteredKeySpace([Cache(tag, "a", kit.Group), Cache(tag, "b", kit.Group), Cache(tag, "c", kit.Group)], tag + ":n:");
        var init = await kit.InitAsync("a", "b");
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), kit.Topology, 0, prefix, kit.Time, TimeSpan.Zero);
        var scripts = new MoveScripts(kit.ControlDb, true, kit.Mux.GetServers().Min(s => s.Version)!);
        var data = new GroupDataOps(scanner, space, kit.Store, kit.Scripts, scripts, kit.Names);
        var inventory = new KeyInventory(scanner, space, kit.Store, kit.Db, prefix, kit.Time);
        var made = new List<string>();
        async Task Set(string key)
        {
            made.Add(prefix + key);
            await kit.Db.StringSetAsync(prefix + key, "v");
        }

        try
        {
            await Set($"{tag}:n:a:k1");
            await Set($"{tag}:n:b:k2");
            await Set($"{tag}:n:c:k3");
            await Set($"{tag}:l:a:k4");
            await Set($"{tag}:l:b:k5");
            await Set($"{tag}:l:c:k6");
            if (prefix.Length > 0)
            {
                kit.Db.StringSet($"{tag}:n:a:bare", "v");
                made.Add($"{tag}:n:a:bare");
            }

            await AssertManagedPurgeAsync(kit, tag, prefix, data, inventory);
        }
        finally
        {
            await Task.WhenAll(made.Select(k => kit.Db.KeyDeleteAsync(k)));
        }
    }

    private static async Task AssertManagedPurgeAsync(StateKit kit, string tag, string prefix, GroupDataOps data, KeyInventory inventory)
    {
        (await data.InspectStandardAsync(kit.Group, CancellationToken.None)).Owned.Should().Be(2, "the stripped key reaches the predicate; c is not managed and the unprefixed key is not found");
        var found = (await inventory.RunAsync(kit.Group, CancellationToken.None))!;
        found.Residue.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 1, ["b"] = 1 });
        found.Movable.Should().Be(2);

        var state = (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!;
        await data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), CancellationToken.None);

        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:n:a:k1")).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:n:b:k2")).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:n:c:k3")).Should().BeTrue();
        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:l:a:k4")).Should().BeTrue();
        (await kit.Db.KeyExistsAsync($"{tag}:n:a:bare")).Should().Be(prefix.Length > 0);
        await data.PurgeInPlaceAsync(kit.Group, new DataGuard(state.Id, null), CancellationToken.None);
        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:l:b:k5")).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(prefix + $"{tag}:l:c:k6")).Should().BeTrue();
    }

    private static KeyMoveCache Cache(string tag, string name, string group) =>
        new(name, group, false, false, false, null, $"{tag}:l:{name}:*", k => $"{tag}:l:{name}:{k}", k => Strip(k, $"{tag}:l:{name}:"), $"{tag}:n:{name}:*", k => $"{tag}:n:{name}:{k}", k => Strip(k, $"{tag}:n:{name}:"));

    // The in-place keys of this cache sit inside its standard pattern: tag:n:old:{key} is the in-place key of caller key {key} and the standard key of caller key old:{key}.
    private static KeyMoveCache Overlapping(string tag, string name, string group) =>
        new(name, group, false, false, false, null, $"{tag}:n:old:*", k => $"{tag}:n:old:{k}", k => Strip(k, $"{tag}:n:old:"), $"{tag}:n:*", k => $"{tag}:n:{k}", k => Strip(k, $"{tag}:n:"));

    // The in-place keys of this cache are head{key}, wherever the head puts them; its standard keys are those of any other cache.
    private static KeyMoveCache Inside(string tag, string name, string group, string head) =>
        Cache(tag, name, group) with { InPlacePattern = head + "*", FormatInPlace = k => head + k, ParseInPlace = k => Strip(k, head) };

    private static string? Strip(string key, string head) => key.StartsWith(head, StringComparison.Ordinal) ? key[head.Length..] : null;
}
