using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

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
        setup.Facts.InstanceMove(Group).Should().BeTrue();
        builder.InstanceMoveGroups.Should().Equal(Group);
        builder.InstanceMove.Should().NotBeNull();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void The_durable_and_hard_expiry_traits_of_a_cache_registration_reach_its_move_cache_and_binding(bool durable, bool hardExpiry)
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var setup = builder.UseInstanceMove(Options(Group), moves => Groups(moves, durable, hardExpiry, Group)).BuildKeyMove()!;

        var cache = setup.Caches.Should().ContainSingle().Subject;
        cache.Durable.Should().Be(durable);
        cache.HardExpiry.Should().Be(hardExpiry);
        var binding = new KeyMoveBinder(null!, null!, setup.Caches).Bind<Item>("items")!;
        binding.Durable.Should().Be(durable, "the instance move's durable rule reads the binding");
        binding.HardExpiry.Should().Be(hardExpiry, "the instance move refuses a hard expiry cache from the binding");
    }

    [Fact]
    public void A_key_move_registers_no_instance_move()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var setup = builder.UseKeyMove(Stages(), moves => Groups(moves, Group)).BuildKeyMove()!;

        setup.Groups.Should().ContainSingle().Which.InstanceMove.Should().BeFalse();
        setup.Facts.InstanceMove(Group).Should().BeFalse();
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

        var act = () => builder.UseInstanceMove(Options(Group, Other), moves => Groups(moves, Group)).BuildKeyMove();

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'{Other}'*AddGroup*");
    }

    [Fact]
    public void An_instance_move_that_lists_a_group_twice_is_refused_at_registration()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group));

        var act = () => builder.UseInstanceMove(Options(Group, Group), moves => Groups(moves, Group));

        act.Should().Throw<InvalidOperationException>().WithMessage($"*'{Group}' is listed twice*");
    }

    [Fact]
    public void A_hash_cache_in_an_instance_move_group_builds_with_its_cap()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group)).AddHash(new RouterHashCacheRegistration<Item>
        {
            Name = "fields",
            Group = Group,
            MaxHashFields = 7,
            Source = new FakeHashBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)),
            RedisKey = key => "l:fields:" + key,
            PendingWindow = TimeSpan.FromSeconds(30),
        });

        var setup = builder.UseInstanceMove(Options(Group), GroupsWithHash).BuildKeyMove()!;

        setup.Caches.Single(cache => cache.Name == "fields").Should().Match<KeyMoveCache>(cache => cache.Kind == KeyMoveKind.Hash && cache.MaxHashFields == 7);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_cache_with_no_source_holds_a_start_only_where_it_waits_for_its_group_to_be_done_and_swept(bool instanceMove)
    {
        var builder = new RouterBuilder().Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, WithoutSource = true, RedisKey = key => key });

        var setup = instanceMove
            ? builder.UseInstanceMove(Options(Group), moves => Groups(moves, Group)).BuildKeyMove()!
            : builder.UseKeyMove(Stages(), moves => Groups(moves, Group)).BuildKeyMove()!;

        var sourceless = setup.Facts.SourcelessCaches(Group);
        if (instanceMove)
        {
            sourceless.Should().BeEmpty();
        }
        else
        {
            sourceless.Should().Equal("items");
        }
    }

    [Fact]
    public void A_hash_cache_with_no_source_is_exempted_by_the_instance_move_like_a_string_cache()
    {
        var builder = new RouterBuilder().Add(Cache("items", Group)).AddHash(new RouterHashCacheRegistration<Item>
        {
            Name = "fields",
            Group = Group,
            WithoutSource = true,
            RedisKey = key => "l:fields:" + key,
            PendingWindow = TimeSpan.FromSeconds(30),
        });

        var setup = builder.UseInstanceMove(Options(Group), GroupsWithHash).BuildKeyMove()!;

        setup.Facts.SourcelessCaches(Group).Should().BeEmpty("the instance hash client attaches in every state, so a restarted node serves the cache without a source");
    }

    [Theory]
    [InlineData(true, "{app}:", false)]
    [InlineData(true, "app:", true)]
    [InlineData(false, "{app}:", false)]
    [InlineData(false, "app:", true)]
    [InlineData(false, "", true)]
    public void A_clustered_side_needs_a_hash_tagged_prefix(bool source, string prefix, bool refused)
    {
        var side = source ? RecordSide.Src : RecordSide.Dst;
        var server = InterceptingProxy.Wrap<IServer>(null!, (method, _) => method.Name == "get_ServerType" ? ServerType.Cluster : null);
        var multiplexer = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetServers) ? new[] { server } : null);
        var database = InterceptingProxy.Wrap<IDatabase>(null!, (method, _) => method.Name == "get_Multiplexer" ? multiplexer : null);
        var connector = InterceptingProxy.Wrap<IRedisConnector>(null!, (method, _) => method.Name == "get_Database" ? database : null);

        var act = () => InstanceMoveHost.RefuseUntaggedCluster(connector, prefix, side);

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*is a cluster*no hash tag*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Theory]
    [InlineData("app:", false, false)]
    [InlineData("app:", true, true)]
    [InlineData("{app}:", true, false)]
    [InlineData("", true, true)]
    public void A_source_that_enforces_slots_needs_a_hash_tagged_prefix(string prefix, bool slotEnforced, bool refused)
    {
        var act = () => InstanceMoveHost.RefuseSplitSourceControl(new MoveKeyNames(prefix, "lib:", slotEnforced));

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage($"*enforces hash slots*'{prefix}' has no hash tag*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    private static void GroupsWithHash(KeyMoveBuilder moves)
    {
        Groups(moves, Group);
        moves.AddCache(new KeyMoveCacheRegistration
        {
            Name = "fields",
            Group = Group,
            InPlacePattern = "fields:*",
            ParseInPlaceKey = key => key,
            StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "fields"),
        });
    }

    private static void Groups(KeyMoveBuilder moves, params string[] groups) => Groups(moves, durable: false, hardExpiry: false, groups);

    private static void Groups(KeyMoveBuilder moves, bool durable, bool hardExpiry, params string[] groups)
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
                Durable = durable,
                HardExpiry = hardExpiry,
            });
        }
    }

    private static InstanceMoveOptions Options(params string[] groups) => new() { Source = Connector(), StageSource = Stages(), Groups = groups, ClockRegressionBound = TimeSpan.Zero };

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
