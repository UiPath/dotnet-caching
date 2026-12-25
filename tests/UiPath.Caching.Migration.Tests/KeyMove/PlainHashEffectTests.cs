using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class PlainHashEffectTests
{
    // A transaction that watches the key is aborted by a write beside it, and the fields stay.
    [Fact]
    public async Task A_field_delete_is_one_command_that_takes_the_write_count_with_the_fields()
    {
        var database = Substitute.For<IDatabase>();
        var transaction = Substitute.For<ITransaction>();
        transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);
        database.CreateTransaction(Arg.Any<object>()).Returns(transaction);
        var scripts = new MoveScripts(database, useScripts: true, serverVersion: null);

        (await scripts.PlainHashAsync("k", new InstanceHashEffect(InstanceHashOp.DeleteFields, ["a", "b"]), MoveScripts.NoExpiry)).Should().BeTrue();

        var deleted = database.ReceivedCalls().Where(call => call.GetMethodInfo().Name == nameof(IDatabaseAsync.HashDeleteAsync)).Should().ContainSingle().Subject.GetArguments();
        ((RedisKey)deleted[0]!).Should().Be((RedisKey)"k");
        ((RedisValue[])deleted[1]!).Should().Equal("a", "b", KnownFieldNames.VersionKey);
        await transaction.DidNotReceiveWithAnyArgs().ExecuteAsync(default);
    }
}
