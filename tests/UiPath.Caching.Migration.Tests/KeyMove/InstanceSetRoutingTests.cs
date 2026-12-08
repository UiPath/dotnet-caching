using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A set cache of a group with an instance move: the router picks the drain switch across the instances, and the plane turns the adopted state into the rules it plans with.
public sealed class InstanceSetRoutingTests : RouterTestBase
{
    private const string Group = "g";

    [Fact]
    public void A_set_cache_of_an_instance_move_group_runs_the_drain_switch()
    {
        var (services, redis) = RealSetCache.Create(RealSetCache.DeadConnection, "ns");
        using var _ = services;
        var routed = new RoutedSetCache(NewCore(), Registration(redis), moves: false);

        routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => Runtime() }).Commit();

        routed.Library.Should().BeOfType<KeyMoveSetClient>();
    }

    [Fact]
    public void A_set_cache_that_the_key_move_setup_names_too_is_refused()
    {
        var (services, redis) = RealSetCache.Create(RealSetCache.DeadConnection, "ns");
        using var _ = services;
        var runtime = Runtime();
        var routed = new RoutedSetCache(NewCore(), Registration(redis), moves: true);

        var attach = () => routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => runtime, KeyMove = new InstanceMovePlane(runtime) });

        attach.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*instance move*in place*");
    }

    [Fact]
    public void A_set_cache_that_is_not_the_redis_set_cache_is_refused()
    {
        var routed = new RoutedSetCache(NewCore(), Registration(new RecordingSetCache()), moves: false);

        var attach = () => routed.Prepare(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => Runtime() });

        attach.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*Redis-only*");
    }

    [Fact]
    public void The_plane_is_closed_without_a_durable_state_and_follows_the_state_otherwise()
    {
        var runtime = Runtime();
        var plane = new InstanceMovePlane(runtime);

        plane.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);
        runtime.Current = State(KeyMoveStates.Copying) with { Durable = false };
        plane.RulesFor(Group).Acting.Should().BeNull("a state that is not durable is not acted on");
        runtime.Current = State(KeyMoveStates.Off) with { Durable = false };
        plane.RulesFor(Group).Acting!.State.Should().Be(KeyMoveStates.Off);
        runtime.Current = State(KeyMoveStates.Copying);
        var rules = plane.RulesFor(Group);
        rules.Acting!.Id.Should().Be("id1");
        plane.RulesFor(Group).Should().BeSameAs(rules, "the rules of one state are built once");
    }

    [Fact]
    public void The_plane_admits_under_the_adopted_state_and_has_no_versions_fallback_or_connection()
    {
        var runtime = Runtime();
        var plane = new InstanceMovePlane(runtime);

        plane.Enter(Group, promotion: false).Should().BeNull();
        FluentActions.Invoking(() => plane.EnterIdle(Group)).Should().Throw<CacheUnavailableException>();
        runtime.Current = State(KeyMoveStates.Copying);
        using (var unit = plane.Enter(Group, promotion: false))
        {
            unit!.Id.Should().Be("id1");
        }

        using (plane.EnterIdle(Group))
        {
            plane.Data.Should().BeNull();
        }

        plane.KeepsSourceFallback(Group, "queue").Should().BeFalse();
        plane.VersionsOf("queue").Should().BeNull();
        plane.Alert(Group, "code", "detail");
    }

    private static InstanceMoveRuntimeStub Runtime() => InstanceMoveRuntimeStub.Detached(new ManualTimeProvider(DateTimeOffset.UnixEpoch)).WithData();

    private static StateRecord State(string state) =>
        new(state, MoverPasses.Forward, 1, "id1", true, 1, string.Empty, null, "queue", StateRecord.HashOfCaches("queue"), string.Empty, string.Empty, string.Empty, string.Empty);

    private static RouterSetCacheRegistration Registration(ISetCache cache) => new() { Name = "queue", Group = Group, Cache = cache, RedisKey = key => "l:" + key };

    private RouterCore NewCore() => new(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
}
