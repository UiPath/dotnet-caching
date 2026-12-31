using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The server barrier over a fake database, transaction and server, so it runs without a replica. <see cref="ServerBarrierMarkTests"/> runs the same cases with the proof by the mark.</summary>
public class ServerBarrierTests
{
    private protected static readonly EndPoint A = new DnsEndPoint("a", 6379);
    private protected static readonly EndPoint B = new DnsEndPoint("b", 6379);

    protected virtual bool Marked => false;

    // What a transaction carries in front of the writes.
    private string[] Proof => Marked ? ["EXISTS", "HGET"] : ["CLIENT", "INFO"];

    [Fact]
    public async Task A_wait_that_confirms_ends_the_barrier_after_one_transaction()
    {
        var fake = new Fake(Marked);

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(1);
        fake.Waits.Should().Be(1);
    }

    [Fact]
    public async Task The_transaction_runs_the_proof_first_then_the_writes_and_never_follows_a_redirect()
    {
        var fake = new Fake(Marked);

        await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false);

        fake.Transactions.Should().Equal([.. Proof, "SET", "EXEC"]);
        fake.InfoArguments.Should().Equal(Marked ? [] : [0]);
        fake.ExecFlags.Should().OnlyContain(flags => flags.HasFlag(CommandFlags.NoRedirect) && flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_demoted_master_is_never_written_to_nor_reported_as_having_no_replica(bool replicaFree)
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Unknown()) };

        (await fake.Barrier(retries: 2, replicaFree).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Waits.Should().Be(0);
        fake.Writes.Should().Be(0);
    }

    [Theory]
    [InlineData(100L, nameof(BarrierOutcome.Confirmed))]
    [InlineData(99L, nameof(BarrierOutcome.NotConfirmed))]
    public async Task A_promoted_registered_replica_is_not_expected_among_its_own_replicas(long replicaOffset, string expected)
    {
        var nodeList = new PromotionNodeList([new DnsEndPoint("r", 6380), new DnsEndPoint("a", 6379)]);
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(100, (6380, replicaOffset))) };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false, nodeList)).ToString().Should().Be(expected);
    }

    [Theory]
    [InlineData(true, nameof(BarrierOutcome.NoReplica))]
    [InlineData(false, nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    public async Task A_promoted_sole_registered_replica_confirms_only_under_the_replica_free_rule(bool replicaFree, string expected)
    {
        var nodeList = new PromotionNodeList([new DnsEndPoint("a", 6379)]);
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)) };

        (await fake.Barrier(retries: 1, replicaFree).WriteAndWaitAsync(Fake.Write, wayBack: false, nodeList)).ToString().Should().Be(expected);
    }

    [Fact]
    public async Task A_promoted_sole_registered_replica_does_not_match_as_a_list_that_was_registered_empty()
    {
        var nodeList = new PromotionNodeList([new DnsEndPoint("a", 6379)]);
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)) };

        var outcome = await fake.Barrier(Rule(nameof(ReplicaRule.Unconfirmed)), retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false, nodeList);

        outcome.Should().Be(BarrierOutcome.ReplicaNodeListMismatch);
    }

    [Theory]
    [InlineData("host-name-primary", nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    [InlineData("same-port-target", nameof(BarrierOutcome.Confirmed))]
    [InlineData("same-host-target", nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    [InlineData("ip-primary", nameof(BarrierOutcome.Confirmed))]
    public async Task Only_the_exact_address_of_the_primary_written_to_leaves_the_expected_replicas(string shape, string expected)
    {
        EndPoint ip = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
        var (primary, targets, replica) = shape switch
        {
            "host-name-primary" => (A, new[] { new DnsEndPoint("10.0.0.1", 6379), new DnsEndPoint("r", 6380) }, 6380),
            "same-port-target" => (A, [new DnsEndPoint("r", 6379), new DnsEndPoint("a", 6379)], 6379),
            "same-host-target" => (A, [new DnsEndPoint("r", 6380), new DnsEndPoint("a", 6379), new DnsEndPoint("a", 6381)], 6380),
            _ => (ip, [new DnsEndPoint("r", 6380), new DnsEndPoint("10.0.0.1", 6379)], 6380),
        };
        var fake = new Fake(Marked) { Identify = _ => primary, Role = _ => Task.FromResult(FakeRoles.Master(100, (replica, 100L))) };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false, new PromotionNodeList(targets))).ToString().Should().Be(expected);
    }

    [Fact]
    public async Task A_master_demoted_after_the_wait_is_not_confirmed()
    {
        // ROLE before the write, then after the WAIT: the second answer of the first attempt is no longer a master.
        var fake = new Fake(Marked) { Role = call => Task.FromResult(call == 1 ? FakeRoles.Unknown() : FakeRoles.Master(1)) };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2, "the whole transaction and WAIT ran again");
        fake.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_different_client_id_after_the_wait_is_not_confirmed_though_no_event_was_delivered()
    {
        // The transaction ran on connection 7; after the WAIT the server says the client is 8: a reconnect, whatever the client has reported.
        var fake = new Fake(Marked) { PostClientId = call => call == 0 ? 8 : 7 };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_run_id_that_changed_with_the_same_client_id_is_not_confirmed()
    {
        // A restarted server can hand out the same client id again, never the same run id.
        var fake = new Fake(Marked) { PostRunId = call => call == 0 ? "restarted" : Fake.Run };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
    }

    [Fact]
    public async Task A_node_demoted_resynced_and_promoted_on_a_surviving_connection_is_not_confirmed()
    {
        // The connection and the process are the same, so the client id and the run id are equal; only the replication id shows that the node started a new history.
        var fake = new Fake(Marked) { PostReplicationId = call => call == 0 ? "repl-other" : Fake.Repl };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2, "the whole transaction and WAIT ran again");
        fake.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_proof_without_a_replication_id_is_never_confirmed()
    {
        var fake = new Fake(Marked) { PostReplicationId = _ => string.Empty };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
    }

    [Fact]
    public async Task A_connection_that_never_proves_the_same_is_never_confirmed()
    {
        var fake = new Fake(Marked) { PostClientId = call => 100 + call };

        (await fake.Barrier(retries: 2).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(3);
    }

    [Fact]
    public async Task No_replica_with_replicas_expected_is_not_confirmed_after_the_retries()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)) };

        (await fake.Barrier(retries: 3, replicaFree: false).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(4, "attempt 0 and one per retry");
        fake.Waits.Should().Be(0);
    }

    [Fact]
    public async Task No_replica_in_a_replica_free_deployment_needs_no_wait_but_a_matching_proof()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)) };

        (await fake.Barrier(replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NoReplica);
        fake.Waits.Should().Be(0);
        fake.Writes.Should().Be(1);
    }

    [Fact]
    public async Task No_replica_needs_the_connection_that_wrote_too()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)), PostClientId = call => call == 0 ? 8 : 7 };

        (await fake.Barrier(replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NoReplica);
        fake.Writes.Should().Be(2, "the first proof did not match, so the writes ran again");
    }

    [Fact]
    public async Task No_replica_is_not_reported_when_the_proof_never_matches()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(0)), PostRunId = call => $"run-{call}" };

        (await fake.Barrier(retries: 1, replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
    }

    [Fact]
    public async Task Replicas_seen_and_then_none_are_not_confirmed_even_when_replica_free()
    {
        var fake = new Fake(Marked) { Role = call => Task.FromResult(FakeRoles.Master(call == 0 ? 1 : 0)), Wait = _ => Task.FromResult(0L) };

        (await fake.Barrier(retries: 2, replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Waits.Should().Be(1);
    }

    [Theory]
    [InlineData(nameof(ReplicaRule.Acknowledged), "none", 1L, nameof(BarrierOutcome.Confirmed), 1)]
    [InlineData(nameof(ReplicaRule.Acknowledged), "denied", 1L, nameof(BarrierOutcome.Confirmed), 1)]
    [InlineData(nameof(ReplicaRule.Acknowledged), "none", 0L, nameof(BarrierOutcome.NotConfirmed), 1)]
    [InlineData(nameof(ReplicaRule.Acknowledged), "one", 0L, nameof(BarrierOutcome.NotConfirmed), 1)]
    [InlineData(nameof(ReplicaRule.Unconfirmed), "none", 1L, nameof(BarrierOutcome.NoReplica), 0)]
    [InlineData(nameof(ReplicaRule.Unconfirmed), "one", 1L, nameof(BarrierOutcome.NoReplica), 0)]
    [InlineData(nameof(ReplicaRule.Unconfirmed), "denied", 1L, nameof(BarrierOutcome.NoReplica), 0)]
    public async Task A_rule_decides_whether_the_wait_is_sent_and_what_it_proves(string rule, string role, long acknowledged, string expected, int waits)
    {
        var fake = new Fake(Marked) { Role = _ => RoleReply(role), Wait = _ => Task.FromResult(acknowledged) };

        (await fake.Barrier(Rule(rule), retries: 0).WriteAndWaitAsync(Fake.Write, wayBack: false)).ToString().Should().Be(expected);
        fake.Waits.Should().Be(waits);
    }

    [Fact]
    public async Task An_unconfirmed_write_on_a_connection_that_was_replaced_is_not_done()
    {
        var fake = new Fake(Marked) { PostClientId = _ => 8 };

        (await fake.Barrier(Rule(nameof(ReplicaRule.Unconfirmed)), retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(0);
    }

    [Fact]
    public async Task The_proof_of_a_failed_wait_is_not_kept_for_a_run_that_sent_none()
    {
        var listed = FakeRoles.Master(1);
        var fake = new Fake(Marked) { Wait = _ => Task.FromResult(0L), Role = _ => Task.FromResult(listed) };
        var barrier = fake.Barrier(retries: 0);
        await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false);
        barrier.FailedWaitProof.Should().NotBeNull();

        listed = FakeRoles.Unknown();
        await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false);

        barrier.FailedWaitProof.Should().BeNull();
    }

    [Theory]
    [InlineData(nameof(ReplicaRule.Acknowledged))]
    [InlineData(nameof(ReplicaRule.Unconfirmed))]
    public async Task A_node_list_decides_whatever_the_rule_is(string rule)
    {
        var registered = new PromotionNodeList([new DnsEndPoint("r", 6380)]);
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(FakeRoles.Master(100, (6380, 100L))) };

        (await fake.Barrier(Rule(rule), retries: 0).WriteAndWaitAsync(Fake.Write, wayBack: false, registered)).Should().Be(BarrierOutcome.Confirmed);
        fake.Waits.Should().Be(1);
    }

    [Theory]
    [InlineData(nameof(ReplicaRule.Unconfirmed), 0, nameof(BarrierOutcome.NoReplica))]
    [InlineData(nameof(ReplicaRule.Unconfirmed), 1, nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    [InlineData(nameof(ReplicaRule.Acknowledged), 0, nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    [InlineData(nameof(ReplicaRule.Listed), 0, nameof(BarrierOutcome.ReplicaNodeListMismatch))]
    public async Task An_empty_node_list_matches_only_an_unconfirmed_side_without_replicas(string rule, int listed, string expected)
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromResult(listed == 0 ? FakeRoles.Master(0) : FakeRoles.Master(100, (6380, 100L))) };

        var outcome = await fake.Barrier(Rule(rule), retries: 0).WriteAndWaitAsync(Fake.Write, wayBack: false, new PromotionNodeList([]));

        outcome.ToString().Should().Be(expected);
        fake.Waits.Should().Be(0);
    }

    [Fact]
    public async Task The_rule_is_read_once_for_each_run()
    {
        var reads = 0;
        var fake = new Fake(Marked) { Wait = _ => Task.FromResult(0L) };
        var barrier = fake.Barrier(() => Task.FromResult(++reads > 0 ? ReplicaRule.Listed : default), retries: 2);

        await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false);

        fake.Writes.Should().Be(3);
        reads.Should().Be(1);
        await barrier.WriteManyAndWaitAsync([Fake.Write], wayBack: false);
        reads.Should().Be(2);
    }

    [Fact]
    public async Task The_rule_is_read_once_for_a_keyed_batch_over_two_primaries()
    {
        var reads = 0;
        var fake = new Fake(Marked) { Identify = call => call is 0 or 2 or 3 ? A : B };
        var barrier = fake.Barrier(() => Task.FromResult(++reads > 0 ? ReplicaRule.Listed : default), retries: 0);

        // The mark is on one primary only, so with it the part on the other one is never proven.
        (await barrier.WriteManyByKeyAndWaitAsync(TwoPrimaries(), wayBack: false)).Should().Be(Marked ? BarrierOutcome.NotConfirmed : BarrierOutcome.Confirmed);

        fake.Waits.Should().Be(2);
        reads.Should().Be(1);
    }

    [Theory]
    [InlineData("zero", true)]
    [InlineData("refused", true)]
    [InlineData("lost", false)]
    [InlineData("timeout", false)]
    [InlineData("zero-then-lost", false)]
    [InlineData("lost-then-zero", false)]
    [InlineData("replaced-then-zero", false)]
    [InlineData("replaced-then-refused", false)]
    public async Task A_wait_that_answers_zero_or_is_refused_is_told_apart_from_a_lost_connection(string shape, bool waitFailed)
    {
        var lost = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost");
        var fake = new Fake(Marked)
        {
            Wait = call => shape switch
            {
                "refused" or "replaced-then-refused" => Task.FromException<long>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'wait' command")),
                "lost" => Task.FromException<long>(lost),
                "timeout" => Task.FromException<long>(new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent)),
                "zero-then-lost" when call > 0 => Task.FromException<long>(lost),
                "lost-then-zero" when call == 0 => Task.FromException<long>(lost),
                _ => Task.FromResult(0L),
            },
            PostClientId = proof => shape.StartsWith("replaced", StringComparison.Ordinal) && proof == 0 ? 8 : 7,
        };
        var barrier = fake.Barrier(retries: 1);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        barrier.LastWaitFailed.Should().Be(waitFailed);
    }

    // Each attempt takes ten seconds, under the first lease of the node. Only a WAIT that answers says that no replica did, also when an error came between.
    // During the answered one another proof found a replica.
    [Theory]
    [InlineData(new[] { "zero", "zero" }, new[] { 10d, 20d })]
    [InlineData(new[] { "lost", "zero", "zero" }, new[] { 10d, 20d })]
    [InlineData(new[] { "lost", "lost" }, new double[0])]
    [InlineData(new[] { "zero", "lost", "zero" }, new[] { 10d, 30d })]
    [InlineData(new[] { "zero", "answered", "zero" }, new[] { 10d, 10d })]
    public async Task The_absence_of_a_replica_counts_from_the_first_attempt_whose_wait_failed(string[] attempts, double[] told)
    {
        var fake = new Fake(Marked);
        var waits = 0;
        fake = new Fake(Marked)
        {
            Wait = _ =>
            {
                fake.Clock.Advance(TimeSpan.FromSeconds(10));
                if (attempts[waits] == "answered")
                {
                    fake.Absence!.Answered();
                }

                return attempts[waits++] == "zero" ? Task.FromResult(0L) : Task.FromException<long>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"));
            },
        };
        var elapsed = new List<double>();
        fake.Absence = new ReplicaAbsence(new ReplicaAbsenceCount(fake.Clock, () => 1), (unanswered, _, _) =>
        {
            elapsed.Add(unanswered.TotalSeconds);
            return Task.FromResult(false);
        });

        (await fake.Barrier(retries: attempts.Length - 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        elapsed.Should().Equal(told);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_confirmed_write_ends_only_the_absence_it_began(bool earlier)
    {
        var fake = new Fake(Marked) { Wait = call => Task.FromResult(call == 0 ? 0L : 1L) };
        var count = new ReplicaAbsenceCount(fake.Clock, () => 1);
        fake.Absence = new ReplicaAbsence(count, (_, _, _) => Task.FromResult(false));
        if (earlier)
        {
            // Another primary of a cluster, which this write says nothing about.
            count.Unanswered(count.Begin(), null);
            fake.Clock.Advance(TimeSpan.FromSeconds(1));
        }

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);

        count.Counting.Should().Be(earlier);
    }

    [Fact]
    public async Task A_failed_wait_is_forgotten_by_the_next_run()
    {
        var fake = new Fake(Marked) { Wait = call => Task.FromResult(call == 0 ? 0L : 1L) };
        var barrier = fake.Barrier(retries: 0);
        await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false);
        barrier.LastWaitFailed.Should().BeTrue();

        (await barrier.WriteFencedAsync(Fake.Write, _ => Task.FromResult(false))).Should().Be(BarrierOutcome.OwnerChanged);

        barrier.LastWaitFailed.Should().BeFalse();
    }

    [Fact]
    public async Task A_failed_wait_on_one_primary_of_a_keyed_batch_is_kept_after_the_next_primary_confirms()
    {
        var fake = new Fake(Marked) { Identify = call => call is 0 or 2 or 3 ? A : B, Wait = call => Task.FromResult(call == 0 ? 0L : 1L) };
        var barrier = fake.Barrier(retries: 0);

        (await barrier.WriteManyByKeyAndWaitAsync(TwoPrimaries(), wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        barrier.LastWaitFailed.Should().BeTrue();
    }

    [Fact]
    public async Task A_rule_that_cannot_be_read_does_not_repeat_the_write()
    {
        var reads = 0;
        var fake = new Fake(Marked);
        var barrier = fake.Barrier(
            () =>
            {
                reads++;
                return Task.FromException<ReplicaRule>(new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent));
            },
            retries: 2);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        (await barrier.WriteManyByKeyAndWaitAsync(TwoPrimaries(), wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        fake.Writes.Should().Be(0);
        reads.Should().Be(2);
        barrier.LastProof.Should().BeNull();
    }

    [Fact]
    public async Task A_master_that_moves_between_the_writes_and_the_wait_is_not_waited_on()
    {
        // Each attempt identifies the owner twice: before the transaction and after it. The second answer of attempt 0 differs.
        var fake = new Fake(Marked) { Identify = call => call == 1 ? B : A };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1, "the attempt that saw the owner move did not wait");
    }

    [Fact]
    public async Task A_wait_that_times_out_on_the_client_is_retried_with_the_whole_transaction()
    {
        var fake = new Fake(Marked) { Wait = call => call == 0 ? Task.FromException<long>(new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent)) : Task.FromResult(1L) };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
    }

    [Fact]
    public async Task An_endpoint_that_cannot_be_resolved_is_not_confirmed_and_never_written_or_waited_on()
    {
        var unresolved = new Fake(Marked) { Identify = _ => null };

        (await unresolved.Barrier(retries: 1, replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        unresolved.Waits.Should().Be(0);
        unresolved.Writes.Should().Be(0);
    }

    [Fact]
    public async Task A_role_that_fails_is_not_confirmed()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromException<Role>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "gone", null, CommandStatus.Unknown)) };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Waits.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_role_that_is_denied_leaves_the_replicas_unknown_and_wait_with_the_proof_decides(bool replicaFree)
    {
        static Task<Role> Denied(int _) => Task.FromException<Role>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User u has no permissions to run the 'role' command"));

        var confirming = new Fake(Marked) { Role = Denied };
        var empty = new Fake(Marked) { Role = Denied, Wait = _ => Task.FromResult(0L) };
        var moved = new Fake(Marked) { Role = Denied, PostClientId = call => call == 0 ? 8 : 7 };

        (await confirming.Barrier(replicaFree: replicaFree).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        confirming.Waits.Should().Be(1);
        confirming.Roles.Should().Be(1, "the ROLE parts are skipped once denied");
        (await empty.Barrier(retries: 1, replicaFree).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed, "0 is not a confirmation and never NoReplica");
        (await moved.Barrier(replicaFree: replicaFree).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        moved.Writes.Should().Be(2, "WAIT of 1 confirms only with a matching proof");
    }

    [Theory]
    [InlineData("MOVED 1234 b:6379")]
    [InlineData("ASK 1234 b:6379")]
    public async Task A_redirect_on_the_transaction_means_not_applied_and_a_new_attempt(string redirect)
    {
        var fake = new Fake(Marked) { Exec = call => call == 0 ? new RedisServerException(RedisErrorKind.None, CommandFlags.None, redirect) : null };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1);
    }

    [Fact]
    public async Task A_transaction_aborted_at_queue_time_is_not_applied_and_repeated()
    {
        var fake = new Fake(Marked) { Exec = call => call == 0 ? new RedisServerException(RedisErrorKind.None, CommandFlags.None, "EXECABORT Transaction discarded because of previous errors.") : null };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1);

        var denied = new Fake(Marked) { Exec = _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "EXECABORT Transaction discarded because of: NOPERM") };
        (await denied.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        denied.Waits.Should().Be(0);
    }

    [Fact]
    public async Task A_transaction_that_stays_redirected_is_not_confirmed_after_the_retries()
    {
        var fake = new Fake(Marked) { Exec = _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ASK 1234 b:6379") };

        (await fake.Barrier(retries: 2).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(3);
        fake.Waits.Should().Be(0);
    }

    [Fact]
    public async Task A_transaction_whose_conditions_failed_wrote_nothing_and_is_repeated()
    {
        var fake = new Fake(Marked) { Committed = call => call > 0 };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1);
    }

    [Theory]
    [InlineData(CommandStatus.Unknown)]
    [InlineData(CommandStatus.Sent)]
    public async Task An_exec_whose_reply_never_arrived_may_have_applied_and_is_not_confirmed_nor_replayed(CommandStatus status)
    {
        var fake = new Fake(Marked)
        {
            ApplyOnFailure = true,
            Exec = _ => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "failover", null, status),
        };
        var barrier = fake.Barrier(retries: 2);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(1);
        fake.Applied.Should().Be(1, "the write applied once and is not sent again");
        fake.Waits.Should().Be(0);
        barrier.LastError.Should().BeOfType<RedisConnectionException>();
    }

    [Fact]
    public async Task An_exec_that_timed_out_after_sending_is_not_confirmed_nor_replayed()
    {
        var fake = new Fake(Marked) { ApplyOnFailure = true, Exec = _ => new RedisTimeoutException(CommandFlags.None, "timeout", CommandStatus.Sent) };
        var barrier = fake.Barrier(retries: 2);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Applied.Should().Be(1);
        barrier.LastError.Should().BeOfType<RedisTimeoutException>();
    }

    [Theory]
    [InlineData("failover")]
    [InlineData("No connection is active/available to service this operation: EXEC")]
    public async Task An_exec_that_was_never_sent_applied_nothing_and_is_repeated(string message)
    {
        var fake = new Fake(Marked)
        {
            Exec = call => call == 0 ? new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, message, null, CommandStatus.WaitingToBeSent) : null,
        };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Writes.Should().Be(2);
        fake.Applied.Should().Be(1, "the first attempt was never sent");
    }

    [Fact]
    public async Task A_queued_command_loses_its_fire_and_forget_flag_before_it_is_forwarded()
    {
        var fake = new Fake(Marked);

        (await fake.Barrier().WriteAndWaitAsync(
            transaction => _ = transaction.StringSetAsync("barriertest:{fake}", "v", flags: CommandFlags.FireAndForget | CommandFlags.DemandMaster),
            wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.QueuedFlags.Should().Equal(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task A_connection_without_admin_runs_the_writes_once_unbound_and_never_confirms()
    {
        var fake = new Fake(Marked) { Admin = false };
        var barrier = fake.Barrier(replicaFree: true);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(1);
        fake.Transactions.Should().Equal(["SET", "EXEC"], "nothing is bound without INFO");
        fake.Waits.Should().Be(0);

        (await new Fake(Marked) { Admin = false, Role = _ => Task.FromResult(FakeRoles.Master(0)) }.Barrier(replicaFree: true).WriteAndWaitAsync(Fake.Write, wayBack: false))
            .Should().Be(BarrierOutcome.NotConfirmed, "not even NoReplica");
    }

    [Theory]
    [InlineData("a:6379", 4000)]
    [InlineData("a:6379,syncTimeout=2000", 1600)]
    [InlineData("a:6379,asyncTimeout=10000", 8000)]
    [InlineData("a:6379,syncTimeout=2000,asyncTimeout=1000", 800)]
    public async Task The_default_timeout_is_eighty_percent_of_the_connections_async_timeout(string configuration, long expected)
    {
        var fake = new Fake(Marked) { Configuration = $"{configuration},allowAdmin=true" };
        var barrier = fake.Barrier();

        barrier.Timeout.Should().Be(TimeSpan.FromMilliseconds(expected));
        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.WaitTimeouts.Should().Equal(expected);
    }

    [Fact]
    public void An_explicit_timeout_overrides_the_derived_one()
    {
        var fake = new Fake(Marked) { Configuration = "a:6379,asyncTimeout=10000,allowAdmin=true" };

        fake.Barrier(timeout: TimeSpan.FromMilliseconds(200)).Timeout.Should().Be(TimeSpan.FromMilliseconds(200));
    }

    [Fact]
    public async Task A_way_back_skips_the_wait_of_a_master_that_failed_within_the_episode_but_still_writes()
    {
        var fake = new Fake(Marked) { Wait = _ => Task.FromResult(0L) };
        var barrier = fake.Barrier(retries: 1);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        var waits = fake.Waits;
        var writes = fake.Writes;

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: true)).Should().Be(BarrierOutcome.SkippedAfterRecentFailure);
        fake.Waits.Should().Be(waits);
        fake.Writes.Should().Be(writes + 1, "the writes are sent once, without a WAIT");
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(0, 1)]
    public async Task An_info_that_answers_busy_once_is_repeated_and_the_next_attempt_confirms(int transactionBusy, int postBusy)
    {
        var fake = new Fake(Marked) { TransactionInfoBusy = transactionBusy, PostInfoBusy = postBusy };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        fake.Aborts.Should().Be(Marked ? 0 : transactionBusy, "a BUSY in the transaction aborts it at queue time");
        fake.Applied.Should().Be(1 + postBusy + (Marked ? transactionBusy : 0), "only a BUSY outside the transaction leaves an applied write behind");
    }

    [Fact]
    public async Task An_info_that_stays_busy_is_not_confirmed_once_the_retries_are_spent_and_never_throws()
    {
        var fake = new Fake(Marked) { TransactionInfoBusy = int.MaxValue };

        (await fake.Barrier(retries: 2).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Aborts.Should().Be(Marked ? 0 : 3);
        fake.Applied.Should().Be(Marked ? 3 : 0, "every attempt was aborted at queue time, or never proven with a mark");
        fake.Waits.Should().Be(0);
    }

    [Fact]
    public async Task A_queued_write_that_fails_at_run_time_after_exec_succeeded_is_not_confirmed_and_never_replayed()
    {
        var fake = new Fake(Marked);
        var barrier = fake.Barrier();

        (await barrier.WriteAndWaitAsync(Fake.WriteWithFailure, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(1, "the transaction was partly applied, so it is not sent again");
        fake.Waits.Should().Be(0);
        barrier.LastError.Should().BeOfType<RedisServerException>().Which.Message.Should().Contain("no such key");
    }

    [Fact]
    public async Task A_run_time_failure_of_a_queued_write_starts_the_recent_failure_episode()
    {
        var fake = new Fake(Marked);
        var barrier = fake.Barrier();

        await barrier.WriteAndWaitAsync(Fake.WriteWithFailure, wayBack: false);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: true)).Should().Be(BarrierOutcome.SkippedAfterRecentFailure);
    }

    [Fact]
    public async Task Every_queued_command_is_observed_whichever_the_caller_awaits()
    {
        // The failing command is queued first and nothing awaits it: the barrier still sees it.
        var fake = new Fake(Marked);

        (await fake.Barrier().WriteAndWaitAsync(Fake.WriteWithFailure, wayBack: false)).Should().NotBe(BarrierOutcome.Confirmed);
        fake.Transactions.Should().Equal([.. Proof, "RENAME", "SET", "EXEC"]);
    }

    [Theory]
    [InlineData("EXECABORT Transaction discarded because of previous errors.")]
    [InlineData("MOVED 1234 b:6379")]
    [InlineData("ASK 1234 b:6379")]
    public async Task An_unbound_write_that_is_refused_returns_the_outcome_and_throws_nothing(string error)
    {
        var fake = new Fake(Marked) { Admin = false, Exec = _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, error) };
        var barrier = fake.Barrier();

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Writes.Should().Be(1);
        barrier.LastError.Should().NotBeNull();
    }

    [Fact]
    public async Task An_unbound_write_with_a_failing_queued_command_returns_the_outcome_and_keeps_the_error()
    {
        var fake = new Fake(Marked) { Admin = false };
        var barrier = fake.Barrier();

        (await barrier.WriteAndWaitAsync(Fake.WriteWithFailure, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        barrier.LastError.Should().BeOfType<RedisServerException>();
    }

    [Theory]
    [InlineData("EXECABORT Transaction discarded because of previous errors.")]
    [InlineData("MOVED 1234 b:6379")]
    public async Task A_way_back_write_after_a_recent_failure_that_is_refused_returns_the_outcome_and_throws_nothing(string error)
    {
        var fake = new Fake(Marked) { Wait = _ => Task.FromResult(0L), Exec = call => call >= 2 ? new RedisServerException(RedisErrorKind.None, CommandFlags.None, error) : null };
        var barrier = fake.Barrier(retries: 1);
        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: true)).Should().Be(BarrierOutcome.SkippedAfterRecentFailure);
        barrier.LastError.Should().NotBeNull();
    }

    [Fact]
    public async Task A_denied_role_with_a_master_in_the_info_confirms_and_one_that_says_replica_after_the_wait_does_not()
    {
        static Task<Role> Denied(int _) => Task.FromException<Role>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User u has no permissions to run the 'role' command"));

        var master = new Fake(Marked) { Role = Denied };
        (await master.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);
        master.Waits.Should().Be(1);

        var demoted = new Fake(Marked) { Role = Denied, PostRole = _ => "slave" };
        (await demoted.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        demoted.Waits.Should().Be(2, "the WAIT ran on both attempts, and the INFO after it never said master");
    }

    [Fact]
    public async Task A_denied_role_with_a_replica_in_the_info_of_the_write_never_waits()
    {
        var fake = new Fake(Marked) { Role = _ => Task.FromException<Role>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User u has no permissions to run the 'role' command")), TransactionRole = "slave" };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);
        fake.Waits.Should().Be(0);
    }

    private protected static Func<Task<ReplicaRule>> Rule(string name) => () => Task.FromResult(Enum.Parse<ReplicaRule>(name));

    private static Task<Role> RoleReply(string shape) => shape switch
    {
        "denied" => Task.FromException<Role>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'role' command")),
        "one" => Task.FromResult(FakeRoles.Master(1)),
        _ => Task.FromResult(FakeRoles.Master(0)),
    };

    private static KeyedWrite[] TwoPrimaries() => [new("barriertest:{a}", Fake.Write), new("barriertest:{b}", Fake.Write)];

    /// <summary>A database, multiplexer, transaction and server whose answers come from delegates, each given its call number.</summary>
    private protected sealed class Fake
    {
        public const string Run = "run-a";
        public const string Repl = "repl-a";

        private readonly FakeMark? _mark;
        private int _identifies;
        private int _posts;
        private EndPoint? _resolved;
        private bool _lastClosed;

        public Fake(bool marked)
        {
            MarkOwner = () => Identify(0);
            _mark = marked ? new FakeMark(() => MarkOwner(), RaisedId, FakeMark.IdOf(Repl)) : null;
        }

        public FakeMark Mark => _mark!;

        public ManualTimeProvider Clock { get; } = new(DateTimeOffset.UnixEpoch);

        public ReplicaAbsence? Absence { get; set; }

        /// <summary>The primary that owns the mark; the first one the barrier resolves by default.</summary>
        public Func<EndPoint?> MarkOwner { get; init; }

        /// <summary>The server that runs the transaction, by write number; the one the barrier resolved by default.</summary>
        public Func<int, EndPoint?>? RanOn { get; init; }

        /// <summary>The error the raise answers with, by number; null lets it run.</summary>
        public Func<int, Exception?> RaiseError { get; init; } = _ => null;

        public Func<int, EndPoint?> Identify { get; init; } = _ => A;

        public string? Configuration { get; init; }

        public bool Admin { get; init; } = true;

        public List<object?> WaitTimeouts { get; } = [];

        public Func<int, Task<Role>> Role { get; init; } = _ => Task.FromResult(FakeRoles.Master(1));

        public Func<int, Task<long>> Wait { get; init; } = _ => Task.FromResult(1L);

        /// <summary>The client id the server reports after the WAIT; the transaction always runs on 7.</summary>
        public Func<int, long> PostClientId { get; init; } = _ => 7;

        public Func<int, string> PostRunId { get; init; } = _ => Run;

        public Func<int, string> PostReplicationId { get; init; } = _ => Repl;

        /// <summary>The exception the transaction's EXEC throws, by write number; null executes it.</summary>
        public Func<int, Exception?> Exec { get; init; } = _ => null;

        /// <summary>Whether the transaction's conditions held, by write number.</summary>
        public Func<int, bool> Committed { get; init; } = _ => true;

        /// <summary>The EXECs sent that were not aborted at queue time.</summary>
        public int Writes { get; private set; }

        /// <summary>The EXECs aborted at queue time by a BUSY reply to a queued INFO: nothing was applied.</summary>
        public int Aborts { get; private set; }

        /// <summary>The writes the server applied: a committed EXEC, or a failed one when <see cref="ApplyOnFailure"/> is set.</summary>
        public int Applied { get; private set; }

        /// <summary>Whether an EXEC that throws had applied its writes before its reply was lost.</summary>
        public bool ApplyOnFailure { get; init; }

        /// <summary>The flags of every SET queued, as the fake received them.</summary>
        public List<CommandFlags> QueuedFlags { get; } = [];

        public int Waits { get; private set; }

        public int Roles { get; private set; }

        public List<CommandFlags> ExecFlags { get; } = [];

        public List<string> Transactions { get; } = [];

        /// <summary>How many INFO replies in the transaction answer BUSY before they succeed.</summary>
        public int TransactionInfoBusy { get; set; }

        /// <summary>How many INFO replies after the WAIT answer BUSY before they succeed.</summary>
        public int PostInfoBusy { get; set; }

        /// <summary>The number of arguments of every INFO sent in the transaction.</summary>
        public List<int> InfoArguments { get; } = [];

        public string TransactionRole { get; init; } = "master";

        /// <summary>The role the INFO after the WAIT reports, by proof number.</summary>
        public Func<int, string> PostRole { get; init; } = _ => "master";

        private RedisKey? MarkKey => _mark is null ? (RedisKey?)null : FakeMark.Key;

        public static void WriteWithFailure(ITransaction transaction)
        {
            _ = transaction.KeyRenameAsync("barriertest:{fake}:missing", "barriertest:{fake}:dst");
            _ = transaction.StringSetAsync("barriertest:{fake}", "v");
        }

        public static void Write(ITransaction transaction) => _ = transaction.StringSetAsync("barriertest:{fake}", "v");

        public ServerBarrier Barrier(Func<Task<ReplicaRule>> rule, int retries) =>
            new(Database(), "barriertest:{fake}", new ManualTimeProvider(DateTimeOffset.UnixEpoch), rule, MarkKey) { Retries = retries };

        public ServerBarrier Barrier(int retries = 3, bool replicaFree = false, TimeSpan? timeout = null)
        {
            var db = Database();
            return timeout is { } explicitTimeout
                ? new ServerBarrier(db, "barriertest:{fake}", new ManualTimeProvider(DateTimeOffset.UnixEpoch), replicaFree, MarkKey) { Retries = retries, Timeout = explicitTimeout }
                : new ServerBarrier(db, "barriertest:{fake}", Clock, replicaFree, MarkKey) { Retries = retries, Absence = Absence };
        }

        private static Task<RedisResult> Busy() =>
            Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE."));

        private static Task<RedisResult> Info(string runId, string replicationId, string role = "master") =>
            Task.FromResult(RedisResult.Create((RedisValue)$"# Server\r\nredis_version:7.4.0\r\nrun_id:{runId}\r\n# Replication\r\nrole:{role}\r\nmaster_replid:{replicationId}\r\n"));

        private static async Task<RedisResult> AsResult(Task<long> value, List<object?>? timeouts = null, object? timeout = null)
        {
            timeouts?.Add(timeout);
            return RedisResult.Create(await value.ConfigureAwait(false));
        }

        private IDatabase Database()
        {
            var configuration = Configuration ?? $"a:6379,allowAdmin={Admin}";
            var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, args) => method.Name switch
            {
                nameof(IConnectionMultiplexer.GetServer) when args[0] is EndPoint endpoint => Server(endpoint),
                "get_Configuration" => configuration,
                _ => throw new NotSupportedException(method.Name),
            });
            return InterceptingProxy.Wrap<IDatabase>(null!, (method, args) => _mark?.Answer(method, args) ?? method.Name switch
            {
                "get_Multiplexer" => mux,
                nameof(IDatabase.IdentifyEndpointAsync) => Task.FromResult(_resolved = Identify(_identifies++)),
                nameof(IDatabase.CreateTransaction) => Transaction(),
                _ => throw new NotSupportedException(method.Name),
            });
        }

        private ITransaction Transaction()
        {
            Transactions.Clear();
            var queueRejected = false;
            return InterceptingProxy.Wrap<ITransaction>(null!, (method, args) =>
            {
                switch (method.Name)
                {
                    case nameof(ITransaction.ExecuteAsync) when args[0] is CommandFlags flags:
                        return RunTransaction(flags, queueRejected);
                    case nameof(ITransaction.ExecuteAsync) when args[0] is "CLIENT":
                        Transactions.Add("CLIENT");
                        return Task.FromResult(RedisResult.Create(7));
                    case nameof(ITransaction.ExecuteAsync) when args[0] is "INFO":
                        Transactions.Add("INFO");
                        InfoArguments.Add(((object[])args[1]!).Length);
                        if (TransactionInfoBusy-- > 0)
                        {
                            queueRejected = true;
                            return Busy();
                        }

                        return Info(Run, Repl, TransactionRole);
                    case nameof(ITransaction.IdentifyEndpointAsync):
                        Transactions.Add("EXISTS");
                        return Task.FromResult(RanOn is null ? _resolved : RanOn(Writes));
                    case nameof(ITransaction.HashGetAsync):
                        Transactions.Add("HGET");
                        return _mark!.Answer(method, args);
                    case nameof(ITransaction.KeyRenameAsync):
                        Transactions.Add("RENAME");
                        return Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR no such key"));
                    case nameof(ITransaction.StringSetAsync):
                        Transactions.Add("SET");
                        QueuedFlags.Add(args.OfType<CommandFlags>().Single());
                        return Task.FromResult(true);
                    default:
                        throw new NotSupportedException(method.Name);
                }
            });
        }

        private Task<bool> RunTransaction(CommandFlags flags, bool queueRejected)
        {
            Transactions.Add("EXEC");
            _mark?.Commands.Add("EXEC");
            ExecFlags.Add(flags);
            if (queueRejected)
            {
                Aborts++;
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "EXECABORT Transaction discarded because of previous errors."));
            }

            var write = Writes++;
            if (Exec(write) is { } failure)
            {
                Applied += ApplyOnFailure ? 1 : 0;
                return Task.FromException<bool>(failure);
            }

            var committed = Committed(write);
            Applied += committed ? 1 : 0;
            return Task.FromResult(committed);
        }

        private string RaisedId(int raise) => RaiseError(raise) is { } error ? throw error : FakeMark.IdOf(PostReplicationId(_posts));

        private int NextWait()
        {
            _mark?.Commands.Add("WAIT");
            return Waits++;
        }

        // The reads around a write: those before it say what the transaction says in the other form, and those after the raise what comes after the WAIT.
        private Task<RedisResult> MarkedRead(string command, string argument)
        {
            _mark!.Commands.Add($"{command} {argument}");
            if (command == "CLIENT")
            {
                return Task.FromResult(RedisResult.Create(_mark.Closing ? PostClientId(_posts) : 7));
            }

            if (argument == "replication")
            {
                return Task.FromResult(RedisResult.Create((RedisValue)$"# Replication\r\nrole:{(_lastClosed ? PostRole(_posts - 1) : TransactionRole)}\r\n"));
            }

            _lastClosed = _mark.CloseRead();
            if (_lastClosed ? PostInfoBusy-- > 0 : TransactionInfoBusy-- > 0)
            {
                return Busy();
            }

            var runId = _lastClosed ? PostRunId(_posts++) : Run;
            return Task.FromResult(RedisResult.Create((RedisValue)$"# Server\r\nredis_version:7.4.0\r\nrun_id:{runId}\r\n"));
        }

        private IServer Server(EndPoint endpoint) => InterceptingProxy.Wrap<IServer>(null!, (method, args) => _mark?.Answer(endpoint, method, args) ?? method.Name switch
        {
            "get_EndPoint" => endpoint,
            nameof(IServer.RoleAsync) => Role(Roles++),
            nameof(IServer.ExecuteAsync) => (string)args[0]! switch
            {
                "WAIT" => AsResult(Wait(NextWait()), WaitTimeouts, ((object[])args[1]!)[1]),
                var command when _mark is not null => MarkedRead(command, (string)((object[])args[1]!)[0]),
                "CLIENT" => Task.FromResult(RedisResult.Create(PostClientId(_posts))),
                "INFO" => PostInfoBusy-- > 0 ? Busy() : Info(PostRunId(_posts), PostReplicationId(_posts), PostRole(_posts++)),
                var other => throw new NotSupportedException(other),
            },
            _ => throw new NotSupportedException(method.Name),
        });
    }
}
