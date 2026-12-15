using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoverTests
{
    [Fact]
    public async Task A_full_pass_counts_the_keys_it_moves_and_leaves_the_ones_it_could_not_move_on_the_gauge_by_cache()
    {
        await using var kit = await OpenAsync(scripts: true);
        await AcknowledgeAsync(kit);
        using var reader = new ProgressReader("group", kit.Group);
        var (moves, differs, other) = (kit.LibraryPrefix + "c1:a", kit.LibraryPrefix + "c1:b", kit.LibraryPrefix + "c3:k");
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup[kit.Group] = ["c1", "c3"];
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, moves), "v");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, other), "v");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, differs), "v2");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, differs), "v1");
        var moved = new List<string>();
        var run = Run(kit, ownership: InstanceKeyOwners.Of(space, kit.Group), cacheOf: InstanceKeyOwners.CacheOf(space, kit.Group), moved: moved.Add);

        await run.PassesAsync(1);
        var blocked = Left(reader.Observe());
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, differs), "v2");
        await run.PassesAsync(1);
        var settled = Left(reader.Observe());
        run.Mover.Reset();
        var reset = Left(reader.Observe());

        moved.Should().BeEquivalentTo(["c1", "c3", "c1"], "the second pass moves the key whose copy was put right");
        blocked.Should().BeEquivalentTo(new Dictionary<string, double> { ["c1"] = 1, ["c3"] = 0 });
        settled.Should().BeEquivalentTo(new Dictionary<string, double> { ["c1"] = 0, ["c3"] = 0 });
        reset.Should().BeEmpty();
    }

    private static Dictionary<string, double> Left(IEnumerable<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> observed) =>
        observed.Where(m => m.Name == KeyMoveTelemetry.KeysLeftInstrument).ToDictionary(m => m.Tags["cache"]!, m => m.Value);
}
