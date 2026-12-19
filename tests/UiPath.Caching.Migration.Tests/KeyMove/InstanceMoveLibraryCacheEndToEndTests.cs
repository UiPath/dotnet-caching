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
    public async Task The_keys_of_a_library_cache_are_copied_with_the_bytes_its_factory_cache_wrote_and_the_factory_cache_reads_them_on_the_destination(bool libraryCacheOnly)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = !libraryCacheOnly, LibraryCacheOnly = libraryCacheOnly });
        var items = new Dictionary<string, Item> { ["7"] = new("seven"), ["Mixed:Case"] = new("mixed"), ["a:b"] = new("nested") };
        foreach (var (key, value) in items)
        {
            await fleet.SeedLibrarySourceAsync(key, value);
        }

        var written = new Dictionary<string, byte[]>();
        foreach (var key in items.Keys)
        {
            written[key] = (await fleet.SourceLibraryBytesAsync(key))!;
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

        foreach (var (key, value) in items)
        {
            (await fleet.DestinationLibraryBytesAsync(key)).Should().Equal(written[key], $"the copy keeps the bytes of '{key}' as the factory wrote them: {fleet.Diagnostics()}");
            (await fleet.SourceLibraryBytesAsync(key)).Should().BeNull($"the drain moved '{key}' off the source");
            (await fleet.LibraryCache(1).GetAsync(key, Ct)).Should().Be(value, $"the factory cache reads '{key}' on the destination");
        }
    }

    // Two groups with a library cache each: the keys of the second group are in no scan of the first, so they neither block its start nor are copied with it.
    [Fact]
    public async Task A_group_moves_while_another_group_holds_a_library_cache_of_its_own_with_keys_on_the_source()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { LibraryCache = true, SecondGroup = true });
        await fleet.SeedLibrarySourceAsync("7", new Item("seven"));
        await fleet.SeedSecondLibrarySourceAsync("9", new Item("nine"));
        var written = (await fleet.SourceLibraryBytesAsync("7"))!;

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        // The group is not closed here: the close of a group counts the keys of every cache on the source, which the second group still holds.
        foreach (var (stage, flag) in Forward.Take(2))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.DrainAsync();
        (await fleet.DestinationLibraryBytesAsync("7")).Should().Equal(written, fleet.Diagnostics());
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
