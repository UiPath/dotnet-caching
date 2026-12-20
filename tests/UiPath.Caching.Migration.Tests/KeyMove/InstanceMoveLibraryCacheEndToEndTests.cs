using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>An instance move of two real servers that also moves a cache the application builds with its cache factory from a library cache definition.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveLibraryCacheEndToEndTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;

    private static readonly (string Stage, int Flag)[] Forward =
    [
        (KeyMoveStates.Preparing, Copying),
        (KeyMoveStates.Copying, Copying),
        (KeyMoveStates.Copied, Copied),
    ];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The second case registers no router cache at all: the router is built through AddCachingRouter with the library cache alone.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_source_keys_of_a_library_cache_are_deleted_and_never_copied_so_the_factory_cache_starts_cold_on_the_destination(bool libraryCacheOnly)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = !libraryCacheOnly, LibraryCacheOnly = libraryCacheOnly });
        var items = new Dictionary<string, Item> { ["7"] = new("seven"), ["Mixed:Case"] = new("mixed"), ["a:b"] = new("nested") };
        foreach (var (key, value) in items)
        {
            await fleet.SeedLibrarySourceAsync(key, value);
        }

        foreach (var key in items.Keys)
        {
            (await fleet.SourceLibraryBytesAsync(key)).Should().NotBeNull();
            (await fleet.DestinationLibraryBytesAsync(key)).Should().BeNull("only the source holds the key before the move");
        }

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);

        foreach (var key in items.Keys)
        {
            (await fleet.SourceLibraryBytesAsync(key)).Should().BeNull($"the move deleted '{key}' from the source: {fleet.Diagnostics()}");
            (await fleet.DestinationLibraryBytesAsync(key)).Should().BeNull($"'{key}' is cache data the factory fills again, so the move copied nothing");
            (await fleet.LibraryCache(1).GetAsync(key, Ct)).Should().BeNull($"the factory cache starts cold on the destination, so '{key}' misses");
        }
    }

    // The factory cache already serves the destination, so what it wrote there before the start is its own: the start does not count it as residue, the move keeps it, and the source's older value is deleted, not published over it.
    [Fact]
    public async Task A_value_the_factory_cache_wrote_on_the_destination_before_the_start_does_not_block_it_and_is_kept()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("older"));
        (await fleet.LibraryCache(1).SetAsync("7", new Item("newer"), Ct)).Should().BeTrue();
        (await fleet.LibraryCache(1).SetAsync("9", new Item("other"), Ct)).Should().BeTrue();
        var newer = (await fleet.DestinationLibraryBytesAsync("7"))!;

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);

        (await fleet.DestinationLibraryBytesAsync("7")).Should().Equal(newer, fleet.Diagnostics());
        (await fleet.SourceLibraryBytesAsync("7")).Should().BeNull("the older source value was deleted");
        (await fleet.LibraryCache(1).GetAsync("9", Ct)).Should().Be(new Item("other"));
    }

    // An abort from Preparing leaves the factory's keys on the destination, and the group starts again over them.
    [Fact]
    public async Task A_move_aborted_in_preparing_starts_again_with_factory_keys_on_the_destination()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("older"));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        (await fleet.LibraryCache(1).SetAsync("9", new Item("during"), Ct)).Should().BeTrue();

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off);
        (await fleet.LibraryCache(1).GetAsync("9", Ct)).Should().Be(new Item("during"), "the abort does not purge the factory's keys");
        (await fleet.SourceLibraryBytesAsync("7")).Should().NotBeNull("nothing was copied or deleted before Copying");

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);

        (await fleet.LibraryCache(1).GetAsync("9", Ct)).Should().Be(new Item("during"));
        (await fleet.SourceLibraryBytesAsync("7")).Should().BeNull();
    }
    // Two groups with a library cache each: the keys of the second group are in no scan of the first, so they neither block its start nor are copied with it.
    [Fact]
    public async Task A_group_moves_while_another_group_holds_a_library_cache_of_its_own_with_keys_on_the_source()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = true, SecondGroup = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("seven"));
        await fleet.SeedSecondLibrarySourceAsync("9", new Item("nine"));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        // The close of the group counts only its own caches: the keys of the second group's cache on the source are no residue of it.
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        (await fleet.SourceLibraryBytesAsync("7")).Should().BeNull(fleet.Diagnostics());
        (await fleet.DestinationSecondLibraryBytesAsync("9")).Should().BeNull("the second group did not move, so its key is not copied");
        (await fleet.SourceSecondLibraryBytesAsync("9")).Should().NotBeNull("the second group's key stays on the source");
    }

    // A routed group beside a group of library caches alone: a routed key on the source has one owner, its own group's cache, and not one per group.
    [Fact]
    public async Task A_group_of_routed_caches_moves_beside_a_group_of_library_caches_alone_while_the_source_holds_routed_keys()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryApplication = true, SecondGroup = true });
        await fleet.SeedRoutedStandardSourceAsync("k0");
        await fleet.SeedSecondLibrarySourceAsync("9", new Item("nine"));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward.Take(2))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copying, fleet.Diagnostics());
        (await fleet.SourceSecondLibraryBytesAsync("9")).Should().NotBeNull("the second group's key stays on the source");
    }

    // The application's own format negotiation keeps a node hash under its namespace, which is the library prefix of the move.
    [Fact]
    public async Task The_node_hash_of_the_applications_own_format_negotiation_on_the_source_does_not_keep_the_move_from_starting()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("seven"));
        await fleet.SeedApplicationNodeListSourceAsync();
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward.Take(2))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copying, fleet.Diagnostics());
    }

    [Fact]
    public async Task A_library_cache_key_on_the_source_that_no_registration_owns_keeps_the_move_from_starting()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryApplication = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("seven"));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        var step = await fleet.StepUntilAsync(outcome => outcome is not null, steps: 3);

        (await fleet.StateAsync()).State.Should().NotBe(KeyMoveStates.Copying, fleet.Diagnostics());
        (await fleet.SourceLibraryBytesAsync("7")).Should().NotBeNull("nothing copied or removed the key");
        step.Should().NotBeNull();
    }
}
