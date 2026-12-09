using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceMoveRegistrationTests
{
    private const string Group = "g1";
    private const string Other = "g2";

    [Fact]
    public void An_instance_move_registers_its_groups_as_instance_moves()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var setup = builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group)).BuildKeyMove()!;

        setup.Groups.Should().ContainSingle().Which.InstanceMove.Should().BeTrue();
        ((IInstanceMoveGroups)setup.Facts).InstanceMove(Group).Should().BeTrue();
        builder.InstanceMoveGroups.Should().Equal(Group);
        builder.InstanceMove.Should().NotBeNull();
    }

    [Fact]
    public void A_key_move_registers_no_instance_move()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var setup = builder.UseKeyMove(Stages(), moves => Groups(moves, Group)).BuildKeyMove()!;

        setup.Groups.Should().ContainSingle().Which.InstanceMove.Should().BeFalse();
        ((IInstanceMoveGroups)setup.Facts).InstanceMove(Group).Should().BeFalse();
        builder.InstanceMoveGroups.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_router_runs_either_a_key_move_or_an_instance_move(bool keyMoveFirst)
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));
        Action second = keyMoveFirst
            ? () => builder.UseKeyMove(Stages(), moves => Groups(moves, Group)).UseInstanceMove(Options(Group), moves => Groups(moves, Group))
            : () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group)).UseKeyMove(Stages(), moves => Groups(moves, Group));

        second.Should().Throw<InvalidOperationException>().WithMessage("*one move*");
    }

    [Fact]
    public void A_group_outside_the_instance_move_is_refused()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group)).Add(Cache("others", Other));

        var act = () => builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group, Other)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'{Other}'*either key moves or an instance move*");
    }

    [Fact]
    public void An_instance_move_group_with_no_registration_is_refused()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseInstanceMove(new InstanceMoveOptions(Group, [Group, Other], Connector(), Stages()), moves => Groups(moves, Group)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'{Other}'*AddGroup*");
    }

    [Fact]
    public void An_instance_move_that_lists_a_group_twice_is_refused_at_registration()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseInstanceMove(new InstanceMoveOptions(Group, [Group, Group], Connector(), Stages()), moves => Groups(moves, Group));

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'{Group}' is listed twice*");
    }

    private static void Groups(KeyMoveBuilder moves, params string[] groups)
    {
        moves.UseLibraryKeyPrefix("lib:");
        foreach (var group in groups)
        {
            var name = group == Group ? "items" : "others";
            moves.AddGroup(group).AddCache(new KeyMoveCacheRegistration
            {
                Name = name,
                Group = group,
                InPlacePattern = name + ":*",
                ParseInPlaceKey = key => key,
                StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", name),
            });
        }
    }

    private static InstanceMoveOptions Options(string group) => new(group, [group], Connector(), Stages());

    private static IntFlagStageSource Stages() => new((_, _, _) => ValueTask.FromResult(0));

    private static IRedisConnector Connector() => InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null);

    private static RouterCacheRegistration<Item> Cache(string name, string group) => new()
    {
        Name = name,
        Group = group,
        Source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
        RedisKey = key => key,
    };
}
