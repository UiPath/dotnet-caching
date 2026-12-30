using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The generation read from the mark: the run id and the id of the mark, and unknown for anything the bracket cannot show.</summary>
public sealed class MarkedGenerationSourceTests
{
    private const string Group = "g1";

    private readonly ManualTimeProvider _time = new(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_generation_is_the_run_id_and_the_id_of_the_mark_inside_one_bracket()
    {
        var server = new FakeMarkServer(_time);

        var generation = await Source(server).ReadAsync(RecordSide.Dst, Ct);

        generation.Should().Be(new ServerGeneration("run1", server.Id!));
        server.Commands.Should().Equal("OWNER", "CLIENT ID", "INFO server", "RAISE", "CLIENT ID", "INFO server", "ROLE", "OWNER");
        generation!.Value.ReplicationId.Should().MatchRegex("^m[0-9a-f]{32}$", "the stored texts split on : | , and #");
        generation.Value.Includes("run1", server.Id!).Should().BeTrue();
    }

    // A stage change reads many pairs while writes wait for it, so each round trip here is a part of that wait.
    [Fact]
    public async Task A_pair_takes_two_round_trips_once_the_owners_are_known()
    {
        var servers = new[] { new FakeMarkServer(_time, "run1", "src"), new FakeMarkServer(_time, "run2", "dst") };
        IGenerationSource source = new MarkedGenerationSource(side => servers[(int)side].Mark, "n1", _time);
        var expected = await source.ReadPairAsync(Ct);
        Array.ForEach(servers, server => server.Commands.Clear());
        var answer = Hold(servers);

        var read = source.ReadPairAsync(Ct);

        // The connection and the process, then the raise with everything that closes the bracket behind it. Nothing is answered until the whole trip is out.
        foreach (var sent in new[] { 2, 7 })
        {
            await UntilAsync(() => servers.All(server => server.Commands.Count == sent), $"{sent} commands to each server");
            var trip = answer;
            answer = Hold(servers);
            trip.SetResult();
        }

        (await read).Should().Be(expected).And.NotBeNull();
        servers[0].Commands.Should().Equal("CLIENT ID", "INFO server", "RAISE", "CLIENT ID", "INFO server", "ROLE", "OWNER");
    }

    [Fact]
    public async Task A_failover_to_another_address_is_read_there_at_once()
    {
        var (first, second) = (new FakeMarkServer(_time, "run1", "first"), new FakeMarkServer(_time, "run2", "second"));
        var source = Source(first);
        await source.ReadAsync(RecordSide.Dst, Ct);

        first.FailOverTo(second);

        (await source.ReadAsync(RecordSide.Dst, Ct)).Should().Be(new ServerGeneration("run2", second.Id!));
        (await source.ReadAsync(RecordSide.Dst, Ct)).Should().Be(new ServerGeneration("run2", second.Id!), "the new owner is the known one now");
    }

    [Fact]
    public async Task A_healthy_server_reads_the_same_from_every_node()
    {
        var server = new FakeMarkServer(_time);

        var first = await Source(server, "n1").ReadAsync(RecordSide.Dst, Ct);
        _time.Advance(TimeSpan.FromSeconds(9));

        (await Source(server, "n2").ReadAsync(RecordSide.Dst, Ct)).Should().Be(first).And.NotBeNull();
    }

    [Fact]
    public async Task A_gap_in_the_raises_reads_as_another_generation()
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);

        var first = await source.ReadAsync(RecordSide.Dst, Ct);
        _time.Advance(TimeSpan.FromSeconds(11));

        (await source.ReadAsync(RecordSide.Dst, Ct)).Should().NotBeNull().And.NotBe(first);
    }

    [Theory]
    [InlineData("reconnect")]
    [InlineData("restart")]
    [InlineData("owner moved")]
    [InlineData("no owner")]
    [InlineData("replica")]
    public async Task A_change_inside_the_bracket_is_unknown(string change)
    {
        var server = new FakeMarkServer(_time);
        server.Before = command =>
        {
            if (command == "RAISE")
            {
                Change(server, change);
            }
        };

        (await Source(server).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData("OWNER")]
    [InlineData("CLIENT ID")]
    [InlineData("INFO server")]
    [InlineData("RAISE")]
    public async Task A_command_that_is_refused_or_times_out_is_unknown(string failing)
    {
        foreach (Exception fault in new Exception[] { Refusal(), new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "MOVED 5000 10.0.0.2:6379"), new TimeoutException(), new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"), new RedisCommandException("admin mode") })
        {
            var server = new FakeMarkServer(_time) { Before = command => ThrowOn(command == failing, fault) };

            (await Source(server).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
        }
    }

    [Fact]
    public async Task The_raise_goes_to_the_inspected_server_while_the_client_routes_the_key_elsewhere()
    {
        var server = new FakeMarkServer(_time);
        var home = server.Owner;
        var owners = 0;
        server.Before = command =>
        {
            // Another owner from the first answer to the closing check, which finds the first one again.
            if (command == "RAISE" || command == "ROUTED")
            {
                server.Owner = new DnsEndPoint("other", 6379);
            }
            else if (command == "OWNER" && owners++ > 0)
            {
                server.Owner = home;
            }
        };

        (await Source(server).ReadAsync(RecordSide.Dst, Ct)).Should().Be(new ServerGeneration("run1", server.Id!));

        server.Commands.Should().Contain("RAISE").And.NotContain("ROUTED");
    }

    [Fact]
    public async Task A_server_that_names_no_run_id_is_unknown_and_gets_no_mark()
    {
        var server = new FakeMarkServer(_time, runId: string.Empty);

        (await Source(server).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
        server.Raises.Should().Be(0);
    }

    [Theory]
    [InlineData("master", true)]
    [InlineData("slave", false)]
    public async Task INFO_gives_the_role_when_ROLE_is_refused(string role, bool known)
    {
        var server = new FakeMarkServer(_time) { InfoRole = role, Before = command => ThrowOn(command == "ROLE", Refusal()) };

        (await Source(server).ReadAsync(RecordSide.Dst, Ct)).HasValue.Should().Be(known);
    }

    [Fact]
    public async Task A_receipt_is_written_with_the_last_raise_and_names_the_expected_mark()
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        var expected = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        server.Commands.Clear();

        var first = await source.TakeReceiptAsync(RecordSide.Dst, Group, expected, Ct);
        var other = await source.TakeReceiptAsync(RecordSide.Dst, "g2", expected, Ct);
        var second = await source.TakeReceiptAsync(RecordSide.Dst, Group, expected, Ct);

        first!.Id.Should().Be(expected.ReplicationId);
        first.Field.Should().Be("p:n1:g1");
        second!.Token.Should().NotBe(first.Token);
        server.Fields[first.Field].Should().Be(second.Token, "a new receipt replaces the last one of the node and the group");
        server.Fields[other!.Field].Should().Be(other.Token, "the receipts of two groups are apart");
        server.Commands.Take(7).Should().Equal("CLIENT ID", "INFO server", "RAISE", "CLIENT ID", "INFO server", "ROLE", "OWNER");
    }

    [Theory]
    [InlineData("id")]
    [InlineData("run")]
    [InlineData("reconnect")]
    [InlineData("restart")]
    [InlineData("owner moved")]
    public async Task No_receipt_is_given_for_a_generation_that_is_not_the_expected_one_or_not_shown(string change)
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        var expected = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        expected = change switch
        {
            "id" => expected with { ReplicationId = "m" + new string('f', 32) },
            "run" => expected with { RunId = "run0" },
            _ => expected,
        };
        server.Before = command =>
        {
            if (command == "RAISE")
            {
                Change(server, change);
            }
        };

        (await source.TakeReceiptAsync(RecordSide.Dst, Group, expected, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_receipt_is_refused_after_a_gap()
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        var expected = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        _time.Advance(TimeSpan.FromSeconds(11));

        (await source.TakeReceiptAsync(RecordSide.Dst, Group, expected, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task The_owner_of_the_mark_reads_as_the_generation_of_the_side_whatever_address_names_it()
    {
        var server = new FakeMarkServer(_time) { Type = ServerType.Cluster };
        var entry = new FakeMarkServer(_time, host: "entry") { Type = ServerType.Cluster };
        var source = Source(server);

        var side = await source.ReadAsync(RecordSide.Dst, Ct);

        (await source.ReadPrimaryAsync(RecordSide.Dst, server.Server, Ct)).Should().Be(side).And.NotBeNull();
        (await source.ReadPrimaryAsync(RecordSide.Dst, entry.Server, Ct)).Should().Be(side, "its run id says that it is the owner");
    }

    [Fact]
    public async Task Another_primary_of_a_cluster_has_no_mark_and_is_never_part_of_the_side()
    {
        var server = new FakeMarkServer(_time) { Type = ServerType.Cluster };
        var other = new FakeMarkServer(_time, "run2") { Type = ServerType.Cluster };
        var source = Source(server);

        var generation = await source.ReadPrimaryAsync(RecordSide.Dst, other.Server, Ct);

        generation.Should().Be(new ServerGeneration("run2", MarkedGenerationSource.NoMark));
        other.Raises.Should().Be(0);
        (await source.ReadAsync(RecordSide.Dst, Ct))!.Value.Includes("run2", MarkedGenerationSource.NoMark).Should().BeFalse();
    }

    [Theory]
    [InlineData("same server", true)]
    [InlineData("server from before a failover", false)]
    [InlineData("no mark", false)]
    [InlineData("replica", false)]
    [InlineData("refused", false)]
    public async Task A_connection_of_a_caller_is_on_the_server_of_a_generation_only_when_it_shows_its_mark_as_a_primary(string seen, bool expected)
    {
        var server = new FakeMarkServer(_time);
        var source = Source(server);
        var generation = (await source.ReadAsync(RecordSide.Dst, Ct))!.Value;
        var before = new FakeMarkServer(_time, "run0");
        if (seen == "server from before a failover")
        {
            (await Source(before).ReadAsync(RecordSide.Dst, Ct)).Should().NotBeNull();
            generation = (await RotateAsync())!.Value;
        }

        server.Role = seen == "replica" ? FakeRoles.Unknown() : server.Role;
        server.Before = _ => ThrowOn(seen == "refused", Refusal());

        (await source.IsOnAsync(RecordSide.Dst, seen is "server from before a failover" or "no mark" ? before.Server : server.Server, generation, Ct)).Should().Be(expected);

        // The fakes count their ids, so the new primary has to make a second one.
        async Task<ServerGeneration?> RotateAsync()
        {
            server.RunId = "run2";
            return await source.ReadAsync(RecordSide.Dst, Ct);
        }
    }

    [Theory]
    [InlineData("same process", true)]
    [InlineData("new primary that raised", false)]
    [InlineData("new primary with the last mark of the old one", false)]
    [InlineData("new primary with the last mark of the old one, whose clock went back", false)]
    [InlineData("old primary that became a replica of the new one", false)]
    [InlineData("no mark", false)]
    [InlineData("refused", false)]
    public async Task A_connection_of_a_caller_is_on_the_process_of_a_run_id_only_when_it_shows_a_raise_of_now_as_a_primary(string seen, bool expected)
    {
        var own = new FakeMarkServer(_time);
        var source = Source(own);
        await source.ReadAsync(RecordSide.Dst, Ct);
        var other = new FakeMarkServer(_time, "run2");
        if (seen != "no mark")
        {
            other.Replicate(own);
        }

        _time.Advance(TimeSpan.FromMilliseconds(seen.EndsWith("went back", StringComparison.Ordinal) ? -1 : 1));
        switch (seen)
        {
            case "new primary that raised":
                await Source(other).ReadAsync(RecordSide.Dst, Ct);
                break;
            case "old primary that became a replica of the new one":
                other.Before = command =>
                {
                    if (command == "TOKEN")
                    {
                        other.Replicate(own);
                        other.Role = FakeRoles.Unknown();
                    }
                };
                break;
            case "refused":
                other.Before = _ => throw Refusal();
                break;
        }

        (await source.IsProcessAsync(RecordSide.Dst, seen == "same process" ? own.Server : other.Server, "run1", Ct)).Should().Be(expected);
        (await source.IsProcessAsync(RecordSide.Dst, own.Server, "run0", Ct)).Should().BeFalse("the move reads another run id now");
    }

    [Theory]
    [InlineData("standalone")]
    [InlineData("replica")]
    [InlineData("refused")]
    [InlineData("side unknown")]
    public async Task A_primary_that_cannot_be_shown_is_unknown(string reason)
    {
        var server = new FakeMarkServer(_time) { Type = ServerType.Cluster, Before = _ => ThrowOn(reason == "side unknown", new TimeoutException()) };
        var other = new FakeMarkServer(_time, "run2")
        {
            Type = reason == "standalone" ? ServerType.Standalone : ServerType.Cluster,
            Role = reason == "replica" ? FakeRoles.Unknown() : FakeRoles.Master(1),
            Before = _ => ThrowOn(reason == "refused", Refusal()),
        };

        (await Source(server).ReadPrimaryAsync(RecordSide.Dst, other.Server, Ct)).Should().BeNull();
    }

    private static TaskCompletionSource Hold(FakeMarkServer[] servers)
    {
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Array.ForEach(servers, server => server.Held = held.Task);
        return held;
    }

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(10));
        while (!condition())
        {
            bound.IsCancellationRequested.Should().BeFalse($"{what} are expected");
            await Task.Yield();
        }
    }

    private static void Change(FakeMarkServer server, string change)
    {
        switch (change)
        {
            case "reconnect":
                server.ClientId++;
                break;
            case "restart":
                server.RunId = "run2";
                break;
            case "owner moved":
                server.Owner = new DnsEndPoint("other", 6379);
                break;
            case "no owner":
                server.Owner = null;
                break;
            case "replica":
                server.Role = FakeRoles.Unknown();
                break;
        }
    }

    private static void ThrowOn(bool fails, Exception fault)
    {
        if (fails)
        {
            throw fault;
        }
    }

    private static RedisServerException Refusal() => new(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM this user has no permissions to run the command");

    private MarkedGenerationSource Source(FakeMarkServer server, string node = "n1") => new(_ => server.Mark, node, _time);
}
