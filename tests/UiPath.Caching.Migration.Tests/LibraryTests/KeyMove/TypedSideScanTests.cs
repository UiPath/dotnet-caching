using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class TypedSideScanTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_page_uses_native_filtering_or_pipelines_the_types_of_all_returned_keys(bool native)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var server = Substitute.For<IServer>();
        var db = Substitute.For<IDatabase>();
        db.Database.Returns(2);
        var types = new TaskCompletionSource<RedisType>[3];
        RedisKey[] keys = ["prefix:s", "prefix:h", "prefix:gone"];
        for (var i = 0; i < keys.Length; i++)
        {
            var type = new TaskCompletionSource<RedisType>(TaskCreationOptions.RunContinuationsAsynchronously);
            types[i] = type;
            db.KeyTypeAsync(keys[i], CommandFlags.DemandMaster).Returns(type.Task);
        }

        var expected = native
            ? new object[] { "42", "MATCH", "prefix:*", "COUNT", 128, "TYPE", "hash" }
            : ["42", "MATCH", "prefix:*", "COUNT", 128];
        RedisKey[] page = native ? ["prefix:h"] : keys;
        server.ExecuteAsync(2, "SCAN", Arg.Is<object[]>(args => args.SequenceEqual(expected)), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)"7"), RedisResult.Create([.. page.Select(RedisResult.Create)])]));
        var capabilities = new SideCapabilities([], ScanMode.PerShard, false, [], []) { TypedScan = native };
        var pending = capabilities.ScanPageAsync(server, db, new MoveScan("prefix:*", KeyMoveKind.Hash), "42", 128, TestContext.Current.CancellationToken);

        if (!native)
        {
            foreach (var key in keys)
            {
                _ = db.Received(1).KeyTypeAsync(key, CommandFlags.DemandMaster);
            }

            clock.Advance(TimeSpan.FromSeconds(1));
            types[0].SetResult(RedisType.String);
            types[1].SetResult(RedisType.Hash);
            types[2].SetResult(RedisType.None);
        }

        var result = await pending;
        result.Cursor.Should().Be("7");
        result.Keys.Should().Equal((RedisKey)"prefix:h");
        if (native)
        {
            _ = db.DidNotReceiveWithAnyArgs().KeyTypeAsync(default);
        }
    }

    [Fact]
    public async Task An_oversized_page_limits_outstanding_types_and_preserves_the_cursor_and_key_order()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var server = Substitute.For<IServer>();
        var db = Substitute.For<IDatabase>();
        var keys = Enumerable.Range(0, 513).Select(i => (RedisKey)$"p:{i}").ToArray();
        var firstChunk = new TaskCompletionSource<RedisType>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        db.KeyTypeAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns(_ =>
        {
            Interlocked.Increment(ref calls);
            return clock.GetUtcNow() == DateTimeOffset.UnixEpoch ? firstChunk.Task : Task.FromResult(RedisType.Hash);
        });
        server.ExecuteAsync(0, "SCAN", Arg.Any<object[]>(), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)"9"), RedisResult.Create([.. keys.Select(RedisResult.Create)])]));

        var scan = SideScan.PageAsync(server, db, new MoveScan("p:*", KeyMoveKind.Hash), "0", 128, typed: false, TestContext.Current.CancellationToken);
        try
        {
            calls.Should().Be(512);
        }
        finally
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            firstChunk.SetResult(RedisType.Hash);
        }

        var page = await scan;
        page.Cursor.Should().Be("9");
        page.Keys.Should().Equal(keys);
        calls.Should().Be(513);
    }
}
