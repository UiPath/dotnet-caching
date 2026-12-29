using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>Where the mark of a side may live, and which primary its generation is read from.</summary>
public sealed class MoveMarksTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("app:", true, true)]
    [InlineData("", true, true)]
    [InlineData("{app}:", true, false)]
    [InlineData("app:", false, false)]
    public void Records_that_can_be_in_another_slot_than_the_mark_are_refused(string prefix, bool cluster, bool refused)
    {
        var check = FluentActions.Invoking(() => MoveMarks.RequireOneSlot(new MoveKeyNames(prefix, "lib:", cluster)));

        if (refused)
        {
            check.Should().Throw<InvalidOperationException>().WithMessage($"*'{prefix}' has no hash tag*");
        }
        else
        {
            check.Should().NotThrow();
        }
    }

    [Fact]
    [Trait("Category", "Integration")]
    public async Task A_connection_that_is_still_on_another_server_at_the_same_address_gives_no_generation()
    {
        Assert.SkipUnless(new TwoServerFixture().Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        await using var marking = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst + ",allowAdmin=true");
        await using var caller = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Dst!);
        await using var elsewhere = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src!);
        var prefix = $"marks{Guid.NewGuid():N}:";
        var names = new MoveKeyNames(prefix, "lib:", cluster: false);
        var database = marking.GetDatabase().WithKeyPrefix(prefix);
        var marks = new MoveMarks(_ => database, names.Mark, "n1", new ManualTimeProvider());
        var address = marking.GetServers().Single().EndPoint;
        var old = InterceptingProxy.Wrap(elsewhere.GetServers().Single(), (method, _) => method.Name == "get_" + nameof(IServer.EndPoint) ? address : InterceptingProxy.Proceed);
        try
        {
            var side = await marks.Generations.ReadAsync(RecordSide.Dst, Ct);

            (await marks.ReadPrimaryAsync(RecordSide.Dst, caller.GetServers().Single(), Ct)).Should().Be(side).And.NotBeNull();
            (await marks.ReadPrimaryAsync(RecordSide.Dst, old, Ct)).Should().BeNull("a scan over it reads the data of the other server");
        }
        finally
        {
            await database.KeyDeleteAsync(names.Mark);
        }
    }

    [Fact]
    [Trait("Category", "Integration")]
    public async Task On_a_cluster_only_the_owner_of_the_mark_has_a_generation_for_the_records_of_a_move()
    {
        var connection = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connection), "Set REDIS_CLUSTER_CONNECTION_STRING to a Redis Cluster to run.");
        await using var marking = await ConnectionMultiplexer.ConnectAsync(connection + ",allowAdmin=true");
        // The connection of the caller has no admin mode, so an answer proves that the one of the marks was asked.
        await using var caller = await ConnectionMultiplexer.ConnectAsync(connection!);
        var prefix = $"{{marks{Guid.NewGuid():N}}}:";
        var names = new MoveKeyNames(prefix, "lib:", cluster: true);
        var database = marking.GetDatabase().WithKeyPrefix(prefix);
        var marks = new MoveMarks(_ => database, names.Mark, "n1", new ManualTimeProvider());
        try
        {
            var side = await marks.Generations.ReadAsync(RecordSide.Dst, Ct);
            var owner = await database.IdentifyEndpointAsync(names.State("g1"));
            side.Should().NotBeNull();

            foreach (var server in caller.GetServers().Where(server => !server.IsReplica))
            {
                var any = await marks.ReadPrimaryAsync(RecordSide.Dst, server, Ct);
                var holder = await marks.ReadRecordOwnerAsync(RecordSide.Dst, server, Ct);
                if (EndPointMatch.Same(server.EndPoint, owner!))
                {
                    any.Should().Be(side);
                    holder.Should().Be(side);
                }
                else
                {
                    any!.Value.ReplicationId.Should().Be(MarkedGenerationSource.NoMark);
                    any.Value.RunId.Should().NotBe(side!.Value.RunId);
                    holder.Should().BeNull("nothing would show that this server lost a write");
                }
            }
        }
        finally
        {
            await database.KeyDeleteAsync(names.Mark);
        }
    }
}
