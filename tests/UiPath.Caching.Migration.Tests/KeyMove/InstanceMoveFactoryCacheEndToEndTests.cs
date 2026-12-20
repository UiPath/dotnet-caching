using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>An instance move of two real servers beside a cache the app's factory builds from a cache definition.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveFactoryCacheEndToEndTests(TwoServerFixture fixture)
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

    [Fact]
    public async Task The_move_completes_and_leaves_every_factory_cache_key_on_both_sides_as_it_was()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { FactoryCache = true });
        await fleet.SeedFactoryCacheSourceAsync("source-only", new Item("a"), keepOnDestination: false);
        await fleet.SeedFactoryCacheSourceAsync("both", new Item("b"), keepOnDestination: true);
        (await fleet.FactoryCache(1).SetAsync("destination-only", new Item("c"), Ct)).Should().BeTrue();

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await fleet.AdvanceAsync(KeyMoveStates.Copying);

        await fleet.WriteSourceFactoryCacheAsync("during-source", [1, 2, 3]);
        (await fleet.FactoryCache(1).SetAsync("during-destination", new Item("d"), Ct)).Should().BeTrue();
        var source = await SnapshotAsync(fleet.SourceFactoryCacheBytesAsync);
        var destination = await SnapshotAsync(fleet.DestinationFactoryCacheBytesAsync);
        source.Keys.Should().BeEquivalentTo("source-only", "both", "during-source");
        destination.Keys.Should().BeEquivalentTo("both", "destination-only", "during-destination");

        foreach (var (stage, flag) in Forward.Skip(2))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);

        (await SnapshotAsync(fleet.SourceFactoryCacheBytesAsync)).Should().BeEquivalentTo(source, $"the move deletes and changes no factory cache key on the source: {fleet.Diagnostics()}");
        (await SnapshotAsync(fleet.DestinationFactoryCacheBytesAsync)).Should().BeEquivalentTo(destination, "the move copies and changes no factory cache key on the destination");
        (await fleet.FactoryCache(1).GetAsync("destination-only", Ct)).Should().Be(new Item("c"));
    }

    [Fact]
    public async Task Without_the_factory_cache_registered_its_source_keys_keep_the_move_from_starting()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.WriteSourceFactoryCacheAsync("source-only", [1]);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.StepUntilAsync(outcome => outcome is not null, steps: 3);

        (await fleet.StateAsync()).State.Should().NotBe(KeyMoveStates.Copying, fleet.Diagnostics());
        (await fleet.SourceFactoryCacheBytesAsync("source-only")).Should().NotBeNull();
    }

    private static async Task<Dictionary<string, byte[]>> SnapshotAsync(Func<string, Task<byte[]?>> read)
    {
        var held = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var key in new[] { "source-only", "both", "destination-only", "during-source", "during-destination" })
        {
            if (await read(key) is { } bytes)
            {
                held[key] = bytes;
            }
        }

        return held;
    }
}
