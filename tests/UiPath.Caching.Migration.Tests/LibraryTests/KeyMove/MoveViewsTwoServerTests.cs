using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MoveViewsTwoServerTests
{
    [Fact]
    public async Task Configured_instance_move_views_use_the_tagged_source_and_unprefixed_destination()
    {
        Assert.SkipUnless(TwoServerFixture.Src is not null && TwoServerFixture.Dst is not null, "Needs two Redis servers.");
        await using var oldServer = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        await using var newServer = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        using var src = Substitute.For<IRedisConnector>();
        using var dst = Substitute.For<IRedisConnector>();
        src.Database.Returns(oldServer.GetDatabase().WithKeyPrefix("{old}:"));
        dst.Database.Returns(newServer.GetDatabase());
        var move = new InstanceMoveSpec(["g"], src, Substitute.For<IMigrationStageSource>()) { ClockRegressionBound = TimeSpan.Zero };

        using var views = await MoveViews.CreateAsync(move, dst, new("{old}:", string.Empty), RedisReadFrom.Master, RedisReadFrom.Master, false, NullLogger.Instance, TestContext.Current.CancellationToken);

        views.SourcePrefixed.Should().BeSameAs(src.Database);
        views.SourceRaw.Should().BeSameAs(oldServer.GetDatabase());
        views.SourceScanPattern("app:*").Should().Be("{old}:app:*");
        views.Destination.Should().BeSameAs(dst.Database);
    }
}
