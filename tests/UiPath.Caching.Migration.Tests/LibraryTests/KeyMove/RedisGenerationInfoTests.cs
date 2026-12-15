using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class RedisGenerationInfoTests
{
    private const string Info = "# Server\r\nrun_id:run1\r\n# Replication\r\nrole:master\r\nmaster_replid:replid1\r\n";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_modern_server_is_asked_for_only_the_server_and_replication_sections()
    {
        var commands = new List<object[]>();
        var server = Server(new Version(7, 4), commands, _ => Info);

        var info = await RedisGenerationInfo.ReadAsync(server, Ct);

        info.Should().Be(Info);
        commands.Should().ContainSingle().Which.Should().Equal("INFO", "server", "replication");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_server_that_restricts_info_to_one_section_is_read_in_full(bool serverError)
    {
        var commands = new List<object[]>();
        var server = Server(new Version(7, 4), commands, call => call.Count == 1
            ? throw (serverError ? new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR syntax error") : new RedisCommandException("one section only"))
            : Info);

        var info = await RedisGenerationInfo.ReadAsync(server, Ct);

        info.Should().Be(Info);
        commands.Select(command => command.Length).Should().Equal(3, 1);
    }

    [Fact]
    public async Task A_server_before_version_seven_is_read_in_full()
    {
        var commands = new List<object[]>();
        var server = Server(new Version(6, 2), commands, _ => Info);

        await RedisGenerationInfo.ReadAsync(server, Ct);

        commands.Should().ContainSingle().Which.Should().Equal("INFO");
    }

    [Fact]
    public async Task A_full_read_that_fails_is_not_hidden()
    {
        var server = Server(new Version(6, 2), [], _ => throw new TimeoutException("no INFO"));

        var read = () => RedisGenerationInfo.ReadAsync(server, Ct);

        await read.Should().ThrowAsync<TimeoutException>();
    }

    [Fact]
    public void A_report_with_both_identities_parses_and_a_primary_needs_the_master_role()
    {
        RedisGenerationInfo.Parse(Info).Should().Be(new ServerGeneration("run1", "replid1"));
        RedisGenerationInfo.ParsePrimary(Info).Should().Be(new ServerGeneration("run1", "replid1"));
        RedisGenerationInfo.ParsePrimary(Info.Replace("role:master", "role:slave", StringComparison.Ordinal)).Should().BeNull();
        RedisGenerationInfo.Parse(Info.Replace("role:master", "role:slave", StringComparison.Ordinal)).Should().NotBeNull();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("role:master\r\nmaster_replid:replid1\r\n")]
    [InlineData("role:master\r\nrun_id:run1\r\n")]
    [InlineData("role:master\r\nrun_id:\r\nmaster_replid:replid1\r\n")]
    [InlineData("role:master\r\nrun_id:run1\r\nmaster_replid:\r\n")]
    public void A_report_missing_an_identity_parses_to_nothing(string? info)
    {
        RedisGenerationInfo.Parse(info).Should().BeNull();
        RedisGenerationInfo.ParsePrimary(info).Should().BeNull();
    }

    private static IServer Server(Version version, List<object[]> commands, Func<List<object[]>, string> reply) =>
        InterceptingProxy.Wrap<IServer>(null!, (method, args) => method.Name switch
        {
            "get_Version" => version,
            "get_EndPoint" => new DnsEndPoint("primary", 6379),
            nameof(IServer.ExecuteAsync) when args[0] is "INFO" => Answer(commands, args, reply),
            _ => throw new NotSupportedException(method.Name),
        });

    private static Task<RedisResult> Answer(List<object[]> commands, object?[] args, Func<List<object[]>, string> reply)
    {
        commands.Add([args[0]!, .. (object[])args[1]!]);
        try
        {
            return Task.FromResult(RedisResult.Create((RedisValue)reply(commands)));
        }
        catch (Exception ex)
        {
            return Task.FromException<RedisResult>(ex);
        }
    }
}
