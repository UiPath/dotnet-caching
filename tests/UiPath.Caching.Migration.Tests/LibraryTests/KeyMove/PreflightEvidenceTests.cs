using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class PreflightEvidenceTests
{
    private static readonly KeyMoveStateOptions Options = new() { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction", ClockSkewBound = Timeout.InfiniteTimeSpan };
    private static readonly EndPoint First = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
    private static readonly EndPoint Second = new IPEndPoint(IPAddress.Parse("10.0.0.2"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_healthy_source_primary_gives_complete_evidence_stamped_when_it_was_read()
    {
        var time = new ManualTimeProvider();
        var primary = new ScriptedPrimary(First);
        var topology = new ScriptedTopology(primary);

        var result = await CheckAsync(topology, RecordSide.Src, time);

        result.Failures.Should().BeEmpty();
        var reading = result.Primaries.Should().ContainSingle().Subject;
        reading.Side.Should().Be(RecordSide.Src);
        reading.At.Should().Be(time.GetUtcNow());
        reading.Endpoint.Should().Be(First);
        reading.AppendOnly.Should().BeTrue();
        topology.Disposed.Should().Be(topology.Opened);
    }

    [Fact]
    public async Task The_evidence_holds_a_reading_of_every_primary()
    {
        var topology = new ScriptedTopology(new ScriptedPrimary(First), new ScriptedPrimary(Second));
        var preflight = await CheckAsync(topology);

        var result = preflight.ToResult();

        result.Ok.Should().BeTrue();
        preflight.Primaries.Select(reading => reading.Endpoint).Should().Equal(First, Second);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_restart_at_an_unchanged_endpoint_fails_the_preflight(bool process)
    {
        var primary = new ScriptedPrimary(First)
        {
            Generation = read => read == 1
                ? "role:master\r\nrun_id:run1\r\nmaster_replid:replid1\r\n"
                : $"role:master\r\nrun_id:{(process ? "run2" : "run1")}\r\nmaster_replid:{(process ? "replid1" : "replid2")}\r\n",
        };

        var result = await CheckAsync(new ScriptedTopology(primary));

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("primary_identity_changed");
        result.Primaries.Should().ContainSingle();
    }

    [Fact]
    public async Task The_identity_is_read_before_and_after_the_evidence()
    {
        var order = new List<string>();
        var primary = new ScriptedPrimary(First);
        var info = primary.Info;
        primary.Info = (section, read) =>
        {
            order.Add(section);
            return info(section, read);
        };
        var generation = primary.Generation;
        primary.Generation = read =>
        {
            order.Add("identity");
            return generation(read);
        };

        await CheckAsync(new ScriptedTopology(primary));

        order.Should().Equal("identity", "memory", "persistence", "identity");
    }

    [Theory]
    [InlineData(1, "timeout")]
    [InlineData(2, "timeout")]
    [InlineData(1, "command")]
    [InlineData(2, "command")]
    [InlineData(1, "no_run_id")]
    [InlineData(2, "no_run_id")]
    [InlineData(1, "replica")]
    [InlineData(2, "replica")]
    public async Task An_identity_that_cannot_be_read_fails_the_preflight(int failingRead, string kind)
    {
        var primary = new ScriptedPrimary(First)
        {
            // A refused section read is retried as a full INFO, which is the next read.
            Generation = read => read != failingRead && !(kind == "command" && read == failingRead + 1)
                ? "role:master\r\nrun_id:run1\r\nmaster_replid:replid1\r\n"
                : kind switch
                {
                    "timeout" => throw new TimeoutException("no INFO"),
                    "command" => throw new RedisCommandException("INFO is not allowed"),
                    "no_run_id" => "role:master\r\nmaster_replid:replid1\r\n",
                    _ => "role:slave\r\nrun_id:run1\r\nmaster_replid:replid1\r\n",
                },
        };

        var result = await CheckAsync(new ScriptedTopology(primary));

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("primary_identity_unreadable");
    }

    [Theory]
    [InlineData(1, 0, 0, "ok", "ok", true)]
    [InlineData(1, 1, 0, "ok", "ok", false)]
    [InlineData(1, 0, 1, "ok", "ok", false)]
    [InlineData(1, 0, 0, "ok", "err", false)]
    [InlineData(1, 0, 0, "err", "ok", false)]
    [InlineData(0, 0, 0, "ok", "ok", false)]
    public async Task An_append_only_file_still_starting_or_failing_is_not_durable_evidence(int enabled, int scheduled, int running, string rewrite, string write, bool durable)
    {
        var persistence = $"# Persistence\r\naof_enabled:{enabled}\r\naof_rewrite_scheduled:{scheduled}\r\naof_rewrite_in_progress:{running}\r\naof_last_bgrewrite_status:{rewrite}\r\naof_last_write_status:{write}\r\n";
        var primary = new ScriptedPrimary(First) { Info = Sections(persistence: persistence) };

        var result = await CheckAsync(new ScriptedTopology(primary));

        result.Failures.Should().BeEmpty();
        result.Primaries.Single().AppendOnly.Should().Be(durable);
    }

    [Theory]
    [InlineData("# Persistence\r\naof_enabled:1\r\naof_last_write_status:ok\r\n")]
    [InlineData("# Persistence\r\naof_enabled:1\r\naof_last_write_status:ok\r\naof_last_bgrewrite_status:ok\r\naof_rewrite_in_progress:0\r\n")]
    public async Task An_append_only_report_missing_a_field_is_not_durable_evidence(string persistence)
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(persistence: persistence) };

        var reading = (await CheckAsync(new ScriptedTopology(primary))).Primaries.Should().ContainSingle().Subject;

        reading.AppendOnly.Should().BeFalse();
    }

    [Theory]
    [InlineData(true, "used_memory:999\r\nmaxmemory:1000\r\n")]
    [InlineData(false, "used_memory:999\r\nmaxmemory:1000\r\n")]
    [InlineData(true, "maxmemory:1000\r\n")]
    [InlineData(false, "maxmemory:1000\r\n")]
    [InlineData(true, "")]
    [InlineData(false, "")]
    public async Task A_server_passes_the_preflight_whatever_memory_it_reports(bool source, string memory)
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(memory: "# Memory\r\n" + memory) };

        var result = await CheckAsync(new ScriptedTopology(primary), source ? RecordSide.Src : RecordSide.Dst);

        result.Failures.Should().BeEmpty();
        result.Primaries.Should().ContainSingle();
    }

    [Fact]
    public async Task A_persistence_report_that_cannot_be_read_fails_the_preflight_and_is_not_a_disabled_one()
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(persistence: null) };

        var result = await CheckAsync(new ScriptedTopology(primary));

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("persistence_unreadable");
        result.Primaries.Single().AppendOnly.Should().BeNull();
    }

    [Theory]
    [InlineData("")]
    [InlineData("# Persistence\r\nloading:0\r\n")]
    public async Task A_persistence_report_that_does_not_name_the_append_only_file_leaves_it_unknown(string persistence)
    {
        var primary = new ScriptedPrimary(First) { Info = Sections(persistence: persistence) };

        var result = await CheckAsync(new ScriptedTopology(primary));

        result.Failures.Should().BeEmpty();
        result.Primaries.Single().AppendOnly.Should().BeNull();
    }

    [Theory]
    [InlineData("probe")]
    [InlineData("open")]
    [InlineData("memory")]
    public async Task One_primary_that_cannot_be_read_does_not_discard_the_others(string broken)
    {
        var bad = new ScriptedPrimary(First)
        {
            Info = Sections(memory: broken == "memory" ? null : ScriptedPrimary.Memory),
        };
        var topology = new ScriptedTopology(bad, new ScriptedPrimary(Second))
        {
            Probe = master => broken == "probe" && master.Equals(First) ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down") : new MasterProbe(0, "noeviction"),
            BeforeOpen = master => broken == "open" && master.Equals(First) ? throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "unreachable") : Task.CompletedTask,
        };

        var result = await CheckAsync(topology);

        var failure = result.Failures.Should().ContainSingle().Subject;
        failure.Code.Should().Be("evidence_unreadable");
        failure.Detail.Should().Contain("10.0.0.1");
        result.Primaries.Should().ContainSingle().Which.Endpoint.Should().Be(Second);
        topology.Disposed.Should().Be(topology.Opened);
    }

    [Fact]
    public async Task The_sampling_time_is_taken_after_the_memory_is_read()
    {
        var time = new ManualTimeProvider();
        var primary = new ScriptedPrimary(First);
        var info = primary.Info;
        primary.Info = (section, read) =>
        {
            if (section == "memory")
            {
                time.Advance(TimeSpan.FromMinutes(7));
            }

            return info(section, read);
        };

        var reading = (await CheckAsync(new ScriptedTopology(primary), RecordSide.Dst, time)).Primaries.Should().ContainSingle().Subject;

        reading.At.Should().Be(DateTimeOffset.UnixEpoch.AddMinutes(7));
    }

    [Theory]
    [InlineData("endpoint")]
    [InlineData("replicas")]
    [InlineData("node_id")]
    [InlineData("epoch")]
    [InlineData("slots")]
    public async Task A_layout_that_changes_while_the_evidence_is_read_fails_the_preflight(string change)
    {
        var primary = new ScriptedPrimary(First);
        var topology = new ScriptedTopology(primary)
        {
            Layout = read =>
            {
                var master = primary.Layout() with { NodeId = "node-1", ConfigEpoch = 3 };
                var changed = change switch
                {
                    "endpoint" => master with { Endpoint = Second },
                    "replicas" => master with { ConfiguredReplicas = 1 },
                    "node_id" => master with { NodeId = "node-2" },
                    "epoch" => master with { ConfigEpoch = 4 },
                    _ => master with { Slots = [new SlotRange(0, 100), new SlotRange(102, HashSlot.Count - 1)] },
                };
                return new ClusterLayout([read == 1 ? master : changed]);
            },
        };

        var result = await CheckAsync(topology);

        result.Failures.Select(failure => failure.Code).Should().Contain("cluster_layout_changed");
        result.Primaries.Should().ContainSingle();
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(2, 1)]
    public async Task A_layout_that_cannot_be_read_fails_the_preflight_instead_of_throwing(int failingRead, int readings)
    {
        var topology = new ScriptedTopology(new ScriptedPrimary(First));
        topology.Layout = read => read == failingRead ? throw new RedisException("no cluster nodes") : topology.Evenly();

        var result = await CheckAsync(topology);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("cluster_layout_unreadable");
        result.Primaries.Should().HaveCount(readings);
    }

    private static Func<string, int, string> Sections(string? memory = ScriptedPrimary.Memory, string? persistence = ScriptedPrimary.Persistence) =>
        (section, _) => (section switch { "memory" => memory, "persistence" => persistence, _ => throw new NotSupportedException(section) }) ?? throw new TimeoutException(section);

    private static Task<InstanceMovePreflight> CheckAsync(ScriptedTopology topology, RecordSide side = RecordSide.Src, ManualTimeProvider? time = null)
    {
        var clock = time ?? new ManualTimeProvider();
        return new PreflightChecker(topology, Options, clock).CheckInstanceAsync(side, clock, Ct);
    }
}
