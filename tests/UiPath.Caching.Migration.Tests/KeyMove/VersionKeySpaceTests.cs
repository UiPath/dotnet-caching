using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The key space of a versioned cache owns the keys of every live version, each mapped through that version's keys, and sets a dead version's keys apart.
public sealed class VersionKeySpaceTests
{
    private static readonly RedisStandardKeyFormat Format = new(RedisKeyFormat.Colon, "lib:n", "items", "version");
    private static readonly SegmentVersionFormat InPlace = new("l:", ":");

    [Fact]
    public void A_key_of_another_live_version_is_owned_on_each_side_with_its_version_and_maps_to_that_version()
    {
        var space = Space(versions: ["v1", "v2"]);

        foreach (var (side, key) in new[] { (MoveSide.Standard, N("k", "v1")), (MoveSide.InPlace, L("k", "v1")) })
        {
            var inspection = space.Inspect("g1", side, key);

            inspection.Owners.Should().Equal("items");
            inspection.Blockers.Should().BeEmpty();
            inspection.Version.Should().Be("v1");
            inspection.Map().Should().Be(new KeyMapping("k", Valid: true, Movable: true));
        }
    }

    [Fact]
    public void A_key_of_the_own_version_carries_no_version()
    {
        var space = Space(versions: ["v1", "v2"]);

        space.Inspect("g1", MoveSide.InPlace, L("k", "v2")).Version.Should().BeNull();
        space.Inspect("g1", MoveSide.Standard, N("k", "v2")).Version.Should().BeNull();
    }

    [Fact]
    public void A_key_of_a_version_absent_from_the_cached_set_blocks_until_verified()
    {
        var space = Space(versions: ["v2"]);

        foreach (var (side, key) in new[] { (MoveSide.Standard, N("k", "v1")), (MoveSide.InPlace, L("k", "v1")) })
        {
            var inspection = space.Inspect("g1", side, key);

            inspection.Owners.Should().BeEmpty();
            inspection.Blockers.Should().Equal(new KeyBlocker("items", RegisteredKeySpace.UnconfirmedVersion));
            inspection.DeadVersionOf.Should().BeNull();
        }
    }

    [Fact]
    public void Before_the_version_set_is_read_a_key_of_another_version_blocks_as_before()
    {
        var space = Space(versions: null);

        foreach (var (side, key) in new[] { (MoveSide.Standard, N("k", "v1")), (MoveSide.InPlace, L("k", "v1")) })
        {
            var inspection = space.Inspect("g1", side, key);

            inspection.Owners.Should().BeEmpty();
            inspection.Blockers.Should().Equal(new KeyBlocker("items", RegisteredKeySpace.UnownedKey));
            inspection.DeadVersionOf.Should().BeNull();
        }
    }

    [Fact]
    public void In_a_compat_set_a_member_key_in_place_maps_to_the_shared_standard_key_and_the_own_unshared_name_is_unused()
    {
        var space = Space(versions: ["v1", "v2"], compatibleWith: ["v1"]);

        var member = space.Inspect("g1", MoveSide.InPlace, L("k", "v1"));
        member.Owners.Should().Equal("items");
        member.Version.Should().Be("v1");
        member.Map().Should().Be(new KeyMapping("k", Valid: true, Movable: true));

        var shared = space.Inspect("g1", MoveSide.Standard, N("k", "v1"));
        shared.Owners.Should().Equal("items");
        shared.Version.Should().BeNull("the shared key is the own version's");

        var unshared = space.Inspect("g1", MoveSide.Standard, N("k", "v2"));
        unshared.Owners.Should().BeEmpty();
        unshared.Blockers.Should().Equal(new KeyBlocker("items", RegisteredKeySpace.UnconfirmedVersion));
        unshared.DeadVersionOf.Should().BeNull();
    }

    private static string L(string key, string version) => InPlace.Format(key, SegmentVersionFormat.Of(version));

    private static string N(string key, string version) => Format.Format(key, new StandardKeyParts(Format.Parts, version));

    private static RegisteredKeySpace Space(string[]? versions, string[]? compatibleWith = null)
    {
        var setup = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item>
            {
                Name = "items",
                Group = "g1",
                Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
                RedisKey = key => L(key, "v2"),
                Version = () => "v2",
                PreviousVersion = "v1",
                StandardKeyFormat = InPlace,
            })
            .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), km => km
                .UseLibraryKeyPrefix("lib:")
                .AddGroup("g1")
                .AddCache(new KeyMoveCacheRegistration
                {
                    Name = "items",
                    Group = "g1",
                    InPlacePattern = "l:*",
                    ParseInPlaceKey = key => key.StartsWith("l:", StringComparison.Ordinal) ? key[(key.LastIndexOf(':') + 1)..] : null,
                    StandardKeyFormat = Format,
                    Version = () => "v2",
                    CompatibleWith = compatibleWith,
                }))
            .BuildKeyMove()!;
        var space = (RegisteredKeySpace)setup.KeySpace;
        space.UseVersions(cacheId => cacheId == "items" ? versions : null);
        return space;
    }
}
