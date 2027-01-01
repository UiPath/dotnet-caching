using System.Net;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The probe of what a WAIT proof needs on every master: CLIENT ID, INFO and a connection with allowAdmin.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class SideProbeProofTests(RedisContainerFixture fixture)
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";
    private static readonly EndPoint A = new DnsEndPoint("a", 6379);
    private static readonly EndPoint B = new DnsEndPoint("b", 6379);

    [Fact]
    public async Task A_master_that_denies_client_id_reports_the_missing_wait_proof_as_a_note()
    {
        var side = new FakeSide(new FakePrimary(A), new FakePrimary(B, Client: Noperm("client|id")));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().BeEmpty();
        caps.Notes("src").Should().Contain($"src: {B} denies CLIENT ID, so a WAIT cannot be proven");
        caps.Denied.Should().Contain($"CLIENT ID@{B}");
    }

    [Fact]
    public async Task A_master_that_denies_info_reports_the_missing_wait_proof_as_a_note()
    {
        var side = new FakeSide(new FakePrimary(A, Info: Noperm("info")), new FakePrimary(B));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("dst").Should().BeEmpty();
        caps.Notes("dst").Should().Contain($"dst: {A} denies INFO, so a WAIT cannot be proven");
        caps.Denied.Should().Contain($"INFO@{A}");
    }

    [Fact]
    public async Task A_connection_without_allow_admin_reports_the_wait_limit_once_for_the_side()
    {
        var admin = new RedisCommandException("This operation is not available unless admin mode is enabled: INFO");
        var side = new FakeSide(new FakePrimary(A, Info: admin, Client: admin), new FakePrimary(B, Info: admin));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().BeEmpty();
        caps.Notes("src").Should().ContainSingle(n => n == "src: a WAIT proof needs allowAdmin on the move connection");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_busy_info_or_client_id_is_inconclusive_and_reports_no_denial(bool info)
    {
        var busy = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.");
        var side = new FakeSide(info ? new FakePrimary(A, Info: busy) : new FakePrimary(A, Client: busy), new FakePrimary(B));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().BeEmpty();
        caps.Failures("dst").Should().BeEmpty();
        caps.Denied.Should().NotContain(d => d.StartsWith("INFO@", StringComparison.Ordinal) || d.StartsWith("CLIENT ID@", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_master_that_answers_both_adds_no_failure()
    {
        var side = new FakeSide(new FakePrimary(A), new FakePrimary(B));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().BeEmpty();
    }

    [Theory]
    [InlineData("-client|id", "denies CLIENT ID")]
    [InlineData("-info", "denies INFO")]
    public async Task A_user_denied_client_id_or_info_can_still_pass_preflight_on_a_real_server(string denial, string expected)
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl, Skip);
        var options = ConfigurationOptions.Parse(fixture.ConnectionString);
        options.AllowAdmin = true;
        await using var adminMux = await ConnectionMultiplexer.ConnectAsync(options);
        var server = adminMux.GetServer(adminMux.GetEndPoints()[0]);
        var user = $"noproof{Guid.NewGuid():N}";
        // A subcommand rule needs Redis 7; before it, denying the whole command still denies CLIENT ID.
        var rule = denial == "-client|id" && fixture.ServerVersion < new Version(7, 0) ? "-client" : denial;
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">noproofpw", "~*", "&*", "+@all", rule);
        try
        {
            var limited = ConfigurationOptions.Parse(fixture.ConnectionString);
            limited.User = user;
            limited.Password = "noproofpw";
            limited.AllowAdmin = true;
            await using var mux = await ConnectionMultiplexer.ConnectAsync(limited);

            var caps = await SideProbe.ProbeAsync(mux.GetDatabase(), $"sidetest:{user}:", $"sidetest:{user}:*", cancellationToken: TestContext.Current.CancellationToken);

            caps.Failures("src").Should().BeEmpty();
            caps.Notes("src").Should().Contain(f => f.Contains(expected, StringComparison.Ordinal) && f.Contains("a WAIT cannot be proven", StringComparison.Ordinal));
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Fact]
    public async Task A_real_connection_without_allow_admin_reports_the_wait_limit()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);

        var caps = await SideProbe.ProbeAsync(mux.GetDatabase(), "sidetest:noadmin:", "sidetest:noadmin:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().BeEmpty();
        caps.Notes("src").Should().Contain("src: a WAIT proof needs allowAdmin on the move connection");
    }

    [Fact]
    public async Task An_instance_side_that_lists_no_replica_is_still_asked_to_wait()
    {
        var side = new FakeSide(new FakePrimary(A, Wait: 1L), new FakePrimary(B, Wait: 1L));

        var caps = await ProbeInstanceSideAsync(side);

        caps.Wait.Should().BeTrue();
        side.Waited.Should().BeEquivalentTo([A, B]);
    }

    [Fact]
    public async Task An_instance_side_that_lists_no_replica_is_asked_once_for_half_a_second()
    {
        var side = new FakeSide(new FakePrimary(A, Wait: 0L), new FakePrimary(B, Wait: new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent)));

        var caps = await ProbeInstanceSideAsync(side);

        caps.Wait.Should().BeFalse();
        side.Waited.Should().BeEquivalentTo([A, B]);
        side.WaitTimeouts.Should().Equal(500, 500);
    }

    [Fact]
    public async Task An_in_place_side_that_lists_no_replica_is_not_asked_to_wait()
    {
        var side = new FakeSide(new FakePrimary(A, Wait: 1L), new FakePrimary(B, Wait: 1L));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", cancellationToken: TestContext.Current.CancellationToken);

        caps.Wait.Should().BeFalse();
        side.Waited.Should().BeEmpty();
    }

    [Theory]
    [InlineData("zero", 0, true)]
    [InlineData("zero", 1, true)]
    [InlineData("timeout", 0, true)]
    [InlineData("timeout", 1, true)]
    [InlineData("refused", 0, true)]
    [InlineData("refused", 1, true)]
    [InlineData("unwritable", 0, false)]
    public async Task A_wait_that_is_asked_and_not_confirmed_is_told_apart_from_one_that_cannot_be_asked(string shape, int listed, bool asked)
    {
        object reply = shape switch
        {
            "timeout" => new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent),
            "refused" => Noperm("wait"),
            _ => 0L,
        };
        var side = new FakeSide(new FakePrimary(A, Replicas: listed, Wait: reply)) { SetFault = shape == "unwritable" ? Noperm("set") : null };

        var caps = await ProbeInstanceSideAsync(side);

        caps.Wait.Should().BeFalse();
        caps.WaitAsked.Should().Be(asked);
    }

    [Fact]
    public async Task A_side_has_been_asked_only_when_every_primary_was()
    {
        var caps = await ProbeInstanceSideAsync(new FakeSide(new FakePrimary(A, Wait: 1L), new FakePrimary(B, Wait: 1L)));
        var oneNotAsked = caps with { Masters = [caps.Masters[0], caps.Masters[1] with { Wait = false }] };

        oneNotAsked.WaitAsked.Should().BeFalse();
    }

    [Fact]
    public async Task A_refused_wait_counts_as_asked_and_its_denial_is_reported()
    {
        var side = new FakeSide(new FakePrimary(A, Wait: Noperm("wait")));

        var caps = await ProbeInstanceSideAsync(side);

        using var scope = new AssertionScope();
        caps.Wait.Should().BeFalse();
        caps.WaitAsked.Should().BeTrue();
        caps.Denied.Should().Contain($"WAIT@{A}");
    }

    [Theory]
    [InlineData(false, 1L, true)]
    [InlineData(true, 1L, true)]
    [InlineData(true, 0L, false)]
    public async Task A_primary_that_shows_no_replica_takes_the_write_its_wait_and_the_delete_on_the_dedicated_connection(bool roleRefused, long reply, bool confirmed)
    {
        var primary = new FakePrimary(A, Role: roleRefused ? Noperm("role") : null, Wait: reply);
        var (application, dedicated) = (new FakeSide(primary), new FakeSide(primary));

        var caps = await SideProbe.ProbeAsync(application.Database, "side:", "side:*", scanBudget: null, unlistedWait: new UnlistedWait(dedicated.Database), cancellationToken: TestContext.Current.CancellationToken);

        using var scope = new AssertionScope();
        caps.Wait.Should().Be(confirmed);
        caps.WaitAsked.Should().BeTrue();
        application.Waited.Should().BeEmpty();
        dedicated.Waited.Should().Equal(A);
        dedicated.WaitTimeouts.Should().Equal(500);
        var written = dedicated.Sets.Should().ContainSingle().Which;
        application.Sets.Should().NotContain(written);
        dedicated.Deletions.Should().ContainSingle().Which.Should().Equal(written);
    }

    [Fact]
    public async Task A_wait_for_a_primary_that_shows_no_replica_takes_the_timeout_it_is_given()
    {
        var side = new FakeSide(new FakePrimary(A, Wait: 0));

        await SideProbe.ProbeAsync(side.Database, "side:", "side:*", scanBudget: null, unlistedWait: new UnlistedWait(side.Database, TimeSpan.FromMilliseconds(1)), cancellationToken: TestContext.Current.CancellationToken);

        side.WaitTimeouts.Should().Equal(1);
    }

    private static Task<SideCapabilities> ProbeInstanceSideAsync(FakeSide side) =>
        SideProbe.ProbeAsync(side.Database, "side:", "side:*", scanBudget: null, unlistedWait: new UnlistedWait(side.Database), cancellationToken: TestContext.Current.CancellationToken);

    private static RedisServerException Noperm(string command) => new(RedisErrorKind.None, CommandFlags.None, $"NOPERM User u has no permissions to run the '{command}' command");
}
