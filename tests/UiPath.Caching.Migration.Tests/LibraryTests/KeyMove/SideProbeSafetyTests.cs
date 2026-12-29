using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The scan capability on every primary, the scan budget on a fake clock, and probe keys that always expire.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class SideProbeSafetyTests(RedisContainerFixture fixture)
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";
    private static readonly EndPoint A = new DnsEndPoint("a", 6379);
    private static readonly EndPoint B = new DnsEndPoint("b", 6379);

    [Fact]
    public async Task A_primary_that_denies_scan_fails_the_gate_though_an_earlier_one_ran_out_of_budget()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var denied = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User u has no permissions to run the 'scan' command");
        var side = new FakeSide(new FakePrimary(A, ScanEndless: true, OnScan: () => clock.Advance(TimeSpan.FromSeconds(10))), new FakePrimary(B, Scan: denied));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", TimeSpan.FromSeconds(5), cancellationToken: TestContext.Current.CancellationToken, timeProvider: clock);

        caps.Scan.Should().Be(ScanMode.None, "B was never shown to answer SCAN, so the side must not pass as Incomplete");
        caps.Denied.Should().Contain($"SCAN@{B}");
        caps.Failures("src").Should().Contain("src: the scan probe failed");
        side.Scanned.Should().Equal([A, B], "each primary got its one capability step before any traversal");
    }

    [Fact]
    public async Task A_primary_without_typed_scan_still_passes_the_plain_scan_gate()
    {
        var noTypedScan = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR syntax error");
        var side = new FakeSide(new FakePrimary(A), new FakePrimary(B, TypedScan: noTypedScan));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Scan.Should().Be(ScanMode.PerShard);
        caps.TypedScan.Should().BeFalse();
        caps.KeyType.Should().BeTrue();
        caps.Failures("src").Should().BeEmpty();
        caps.Denied.Should().BeEmpty();
    }

    [Fact]
    public async Task The_scan_gate_requires_a_way_to_distinguish_strings_and_hashes()
    {
        var noTypedScan = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR syntax error");
        var noType = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM no TYPE");
        var side = new FakeSide(new FakePrimary(A), new FakePrimary(B, TypedScan: noTypedScan, Type: noType));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Scan.Should().Be(ScanMode.PerShard);
        caps.KeyType.Should().BeFalse();
        caps.Denied.Should().Contain($"TYPE@{B}");
        caps.Failures("src").Should().ContainSingle().Which.Should().Contain("neither SCAN TYPE nor TYPE");
    }

    [Fact]
    public async Task Plain_and_typed_scans_run_in_the_side_views_database()
    {
        var side = new FakeSide(new FakePrimary(A)) { DatabaseIndex = 5 };

        await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        side.ScannedDatabases.Should().Equal(5, 5, 5);
    }

    [Fact]
    public async Task A_server_before_6_2_that_reads_NOMKSTREAM_as_an_id_has_streams()
    {
        var side = new FakeSide(new FakePrimary(A));
        side.KeyCommandFaults["XADD"] = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR Invalid stream ID specified as stream command argument");

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Streams.Should().BeTrue();
        caps.Denied.Should().BeEmpty();
    }

    [Theory]
    [InlineData("TYPE", "LOADING")]
    [InlineData("TYPE", "BUSY")]
    [InlineData("TYPE", "timeout")]
    [InlineData("TYPE", "connection")]
    [InlineData("SCAN", "timeout")]
    [InlineData("SCAN", "LOADING")]
    [InlineData("SCAN TYPE", "BUSY")]
    [InlineData("SCAN TYPE", "connection")]
    [InlineData("DEL", "LOADING")]
    [InlineData("PEXPIRE", "BUSY")]
    [InlineData("CONFIG", "timeout")]
    [InlineData("INFO persistence", "LOADING")]
    [InlineData("PUBLISH", "connection")]
    public async Task A_transient_probe_error_is_propagated(string command, string condition)
    {
        var fault = TransientError(condition);
        var primary = command switch
        {
            "TYPE" => new FakePrimary(A, Type: fault),
            "SCAN" => new FakePrimary(A, Scan: fault),
            "SCAN TYPE" => new FakePrimary(A, TypedScan: fault),
            "CONFIG" => new FakePrimary(A, Config: fault),
            "INFO persistence" => new FakePrimary(A, AofConfig: string.Empty, PersistenceFault: fault),
            _ => new FakePrimary(A),
        };
        var side = new FakeSide(primary)
        {
            DeleteFault = command == "DEL" ? fault : null,
            ExpireFault = command == "PEXPIRE" ? fault : null,
            PublishFault = command == "PUBLISH" ? fault : null,
        };
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);

        var result = await FluentActions.Awaiting(() => SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: clock, cancellationToken: TestContext.Current.CancellationToken))
            .Should().ThrowAsync<Exception>();

        result.Which.Should().BeSameAs(fault);
    }

    [Fact]
    public async Task An_unknown_scan_command_is_unavailable_without_an_acl_denial()
    {
        var unknown = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'SCAN'");
        var side = new FakeSide(new FakePrimary(A, Scan: unknown));

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Scan.Should().Be(ScanMode.None);
        caps.Denied.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unknown_delete_command_still_fails_the_gate()
    {
        var unknown = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'DEL'");
        var side = new FakeSide(new FakePrimary(A)) { DeleteFault = unknown };

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Failures("src").Should().ContainSingle().Which.Should().Contain("refuses DEL");
        caps.Denied.Should().BeEmpty();
    }

    [Fact]
    public async Task An_unsafe_probe_reports_that_its_script_and_transaction_checks_were_skipped()
    {
        var denied = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM");
        var side = new FakeSide(new FakePrimary(A)) { DeleteFault = denied, ExpireFault = denied };

        var caps = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        caps.Masters.Single().Failures("src").Should().ContainSingle().Which
            .Should().Contain("skipped").And.Contain("DEL").And.Contain("PEXPIRE");
        caps.Denied.Should().BeEquivalentTo([$"DEL@{A}", $"PEXPIRE@{A}"]);
    }

    [Fact]
    public async Task The_key_used_for_capability_checks_is_in_the_final_cleanup()
    {
        var side = new FakeSide(new FakePrimary(A));

        await SideProbe.ProbeAsync(side.Database, "side:", "side:*", timeProvider: new ManualTimeProvider(DateTimeOffset.UnixEpoch), cancellationToken: TestContext.Current.CancellationToken);

        side.Deletions[^1].Should().ContainSingle(key => key.EndsWith(":caps", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Append_only_persistence_must_be_confirmed_by_config_or_persistence_info_on_each_primary()
    {
        var noConfig = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM no CONFIG");
        var yes = new FakePrimary(A, AofConfig: "yes");
        var viaInfo = new FakePrimary(B, Config: noConfig, AofInfo: "1");
        var ct = TestContext.Current.CancellationToken;

        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var enabled = await SideProbe.ProbeAsync(new FakeSide(yes, viaInfo).Database, "side:", "side:*", timeProvider: clock, cancellationToken: ct);
        var disabled = await SideProbe.ProbeAsync(new FakeSide(yes, viaInfo with { AofInfo = "0" }).Database, "side:", "side:*", timeProvider: clock, cancellationToken: ct);
        var unknown = await SideProbe.ProbeAsync(new FakeSide(yes, viaInfo with { AofInfo = null }).Database, "side:", "side:*", timeProvider: clock, cancellationToken: ct);

        enabled.AppendOnlyPersistence.Should().BeTrue();
        disabled.Masters[1].AppendOnlyPersistence.Should().BeFalse();
        disabled.AppendOnlyPersistence.Should().BeFalse();
        unknown.Masters[1].AppendOnlyPersistence.Should().BeNull();
        unknown.AppendOnlyPersistence.Should().BeFalse();
    }

    [Theory]
    [InlineData("-evalsha", "EVALSHA")]
    [InlineData("-script", "SCRIPT LOAD")]
    public async Task The_script_capability_requires_load_and_execution_by_sha(string rule, string command)
    {
        await ProbeWithAclAsync(rule, caps =>
        {
            caps.Scripts.Should().BeFalse();
            caps.Masters.Should().ContainSingle().Which.Transactions.Should().BeTrue();
            caps.Denied.Should().Contain(d => d.StartsWith(command + "@", StringComparison.Ordinal));
        });
    }

    [Fact]
    public async Task Rename_is_optional_on_both_script_and_transaction_sides()
    {
        await ProbeWithAclAsync("-rename", caps =>
        {
            caps.Scripts.Should().BeTrue();
            caps.Masters.Should().ContainSingle().Which.Transactions.Should().BeTrue();
        });
    }

    [Theory]
    [InlineData("-pttl", "PTTL")]
    [InlineData("-hscan", "HSCAN")]
    [InlineData("-xadd", "XADD")]
    [InlineData("-xreadgroup", "XREADGROUP")]
    [InlineData("-publish", "PUBLISH")]
    [InlineData("-subscribe", "SUBSCRIBE")]
    public async Task Probed_cache_and_transport_acl_denials_name_the_command(string rule, string command)
    {
        await ProbeWithAclAsync(rule, caps =>
            caps.Denied.Should().Contain(d => d.StartsWith(command + "@", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData("-sadd", "SADD")]
    [InlineData("-sismember", "SISMEMBER")]
    [InlineData("-hget", "HGET")]
    public async Task Missing_checked_commands_refuse_both_paths_and_name_the_command(string rule, string command)
    {
        await ProbeWithAclAsync(rule, caps =>
        {
            caps.Scripts.Should().BeFalse();
            caps.Masters.Single().Transactions.Should().BeFalse();
            var endpoint = caps.Masters.Single().EndPoint;
            caps.Failures("dst").Should().Contain(reason =>
                reason.StartsWith("dst:", StringComparison.Ordinal) &&
                reason.Contains(command + "@" + endpoint, StringComparison.OrdinalIgnoreCase));
        });
    }

    [Fact]
    public async Task The_scan_budget_follows_the_injected_clock()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var side = new FakeSide(new FakePrimary(A, ScanEndless: true, OnScan: () => clock.Advance(TimeSpan.FromSeconds(10))));
        var ct = TestContext.Current.CancellationToken;

        var bounded = await SideProbe.ProbeAsync(side.Database, "side:", "side:*", TimeSpan.FromSeconds(25), cancellationToken: ct, timeProvider: clock);

        bounded.Scan.Should().Be(ScanMode.Incomplete);
        side.Scanned.Should().HaveCount(4, "one capability step, then steps at 10 s, 20 s and 30 s of a 25 s budget that began after the first");

        var finished = await SideProbe.ProbeAsync(new FakeSide(new FakePrimary(A)).Database, "side:", "side:*", TimeSpan.FromSeconds(25), cancellationToken: ct, timeProvider: clock);
        finished.Scan.Should().Be(ScanMode.PerShard);
    }

    [Fact]
    public async Task A_script_that_fails_halfway_with_del_denied_leaves_keys_that_expire_and_reports_the_cleanup()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var admin = ConfigurationOptions.Parse(fixture.ConnectionString);
        admin.AllowAdmin = true;
        await using var adminMux = await ConnectionMultiplexer.ConnectAsync(admin);
        var server = adminMux.GetServer(adminMux.GetEndPoints()[0]);
        var user = $"nodel{Guid.NewGuid():N}";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">nodelpw", "~*", "&*", "+@all", "-del", "-unlink", "-get");
        var db = adminMux.GetDatabase();
        var prefix = $"sidetest:nodel:{Guid.NewGuid():N}:";
        try
        {
            var limited = ConfigurationOptions.Parse(fixture.ConnectionString);
            limited.User = user;
            limited.Password = "nodelpw";
            await using var mux = await ConnectionMultiplexer.ConnectAsync(limited);

            var caps = await SideProbe.ProbeAsync(mux.GetDatabase(), prefix, $"{prefix}*", cancellationToken: TestContext.Current.CancellationToken);

            caps.Denied.Should().Contain(d => d.StartsWith("DEL@", StringComparison.Ordinal));
            caps.Uncleaned.Should().ContainSingle();
            caps.Notes("src").Should().Contain(n => n.Contains("could not delete its probe keys", StringComparison.Ordinal) && n.Contains(caps.Uncleaned[0].ToString()!, StringComparison.Ordinal));
            var leftovers = server.Keys(pattern: $"{prefix}*").ToArray();
            leftovers.Should().NotBeEmpty("the script created its key before GET was denied");
            foreach (var key in leftovers)
            {
                (await db.KeyTimeToLiveAsync(key)).Should().NotBeNull($"{key} was created with its expiry");
            }
        }
        finally
        {
            await db.KeyDeleteAsync([.. server.Keys(pattern: $"{prefix}*")]);
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    private static Exception TransientError(string condition) => condition switch
    {
        "timeout" => new RedisTimeoutException(CommandFlags.None, "reply timed out", CommandStatus.Sent),
        "connection" => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "reply lost", null, CommandStatus.Sent),
        _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, condition + " try again"),
    };

    private async Task ProbeWithAclAsync(string rule, Action<SideCapabilities> verify)
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl, Skip);
        var options = ConfigurationOptions.Parse(fixture.ConnectionString);
        options.AllowAdmin = true;
        await using var admin = await ConnectionMultiplexer.ConnectAsync(options);
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        var user = $"sideprobe{Guid.NewGuid():N}";
        var prefix = $"sidetest:{user}:";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">probepw", "~*", "&*", "+@all", rule);
        try
        {
            options.User = user;
            options.Password = "probepw";
            await using var limited = await ConnectionMultiplexer.ConnectAsync(options);
            var clock = new ManualTimeProvider(fixture.TimeOrigin);
            var caps = await SideProbe.ProbeAsync(limited.GetDatabase(), prefix, prefix + "*", timeProvider: clock, peerOptions: options, cancellationToken: TestContext.Current.CancellationToken);

            verify(caps);
            server.Keys(pattern: prefix + "*").Should().BeEmpty();
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }
}
