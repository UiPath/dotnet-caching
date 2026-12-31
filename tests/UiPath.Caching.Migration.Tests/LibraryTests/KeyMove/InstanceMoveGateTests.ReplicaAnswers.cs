using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData("Src", true, null, null)]
    [InlineData("Src", false, "wait_unconfirmed:one:1", "src:no_replica_answers")]
    [InlineData("Dst", false, "wait_unconfirmed:one:1", "dst:no_replica_answers")]
    [InlineData("Src", true, "aof_off:one:1", null)]
    [InlineData("Dst", false, "probe_failed:one:1", "dst:unreadable:probe_failed")]
    public async Task A_confirmed_side_passes_only_while_a_replica_answers(string asked, bool confirmed, string? reason, string? failure)
    {
        var input = Answering(Ready() with { ReplicaModes = Modes(ReplicaMode.Confirmed) }, Enum.Parse<RecordSide>(asked), confirmed, reason);

        var failures = await InstanceMoveGates.UnansweredSidesAsync(input, Ct);

        failures.Select(found => found.ToString()).Should().Equal(failure is null ? [] : ["instance.replica_evidence:" + failure]);
    }

    [Fact]
    public async Task An_unconfirmed_side_is_not_asked()
    {
        var asked = 0;
        Task<InstanceDurabilityReading?> AskAsync(ServerGeneration generation, CancellationToken cancellationToken)
        {
            asked++;
            return Task.FromResult<InstanceDurabilityReading?>(null);
        }

        var ready = Ready();
        var input = ready with
        {
            Source = ready.Source with { ReadStartWait = AskAsync },
            Destination = ready.Destination with { ReadStartWait = AskAsync },
            ReplicaModes = Modes(ReplicaMode.Unconfirmed),
        };

        (await InstanceMoveGates.UnansweredSidesAsync(input, Ct)).Should().BeEmpty();

        asked.Should().Be(0);
    }

    [Fact]
    public async Task A_mode_that_cannot_be_read_does_not_pass()
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(Task.FromException<ReplicaMode?>(new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent)));

        var failures = await InstanceMoveGates.UnansweredSidesAsync(Ready() with { ReplicaModes = new ReplicaRules(modes, _ => true) }, Ct);

        failures.Select(found => found.ToString()).Should().Equal("instance.replica_evidence:src:unreadable:read_timeout", "instance.replica_evidence:dst:unreadable:read_timeout");
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "none", 0, KeyMoveStates.Preparing, "fwd", 0, false)]
    [InlineData(KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Switching, "fwd", 0, true)]
    [InlineData(KeyMoveStates.Switching, "fwd", 0, KeyMoveStates.Copying, "fwd", 1, true)]
    [InlineData(KeyMoveStates.Preparing, "fwd", 0, KeyMoveStates.Copying, "fwd", 1, true)]
    [InlineData(KeyMoveStates.Copying, "fwd", 1, KeyMoveStates.Copied, "fwd", 1, true)]
    [InlineData(KeyMoveStates.Copied, "fwd", 1, KeyMoveStates.Done, "fwd", 1, true)]
    [InlineData(KeyMoveStates.Copying, "fwd", 1, KeyMoveStates.Preparing, "rev", 1, false)]
    [InlineData(KeyMoveStates.Preparing, "rev", 1, KeyMoveStates.Copying, "rev", 1, false)]
    [InlineData(KeyMoveStates.Copying, "rev", 1, KeyMoveStates.Copied, "rev", 1, false)]
    [InlineData(KeyMoveStates.Copied, "rev", 1, KeyMoveStates.Off, "none", 0, false)]
    public void Only_a_forward_stage_change_past_the_start_asks_the_replicas(string from, string fromDirection, int fromPopulation, string to, string direction, int population, bool asks)
    {
        var prior = PlannerKit.State(from, fromDirection, nPop: fromPopulation);
        var target = TwoServerKit.Target(prior, to) with { Direction = direction, NPop = population };

        StageDriver.AsksReplicas(InstanceGateApproval.ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop).Name, target).Should().Be(asks);
    }

    private static ReplicaRules Modes(ReplicaMode mode)
    {
        var modes = Substitute.For<IReplicaModes>();
        modes.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(mode);

        // Without a stored mode the writes would wait the other way round.
        return new ReplicaRules(modes, _ => mode == ReplicaMode.Unconfirmed);
    }

    private static InstanceMoveGateInput Answering(InstanceMoveGateInput input, RecordSide role, bool confirmed, string? reason)
    {
        InstanceMoveGateSide Read(InstanceMoveGateSide side) => side with { ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(role, input.Time, confirmed, reason)) };
        return role == RecordSide.Src ? input with { Source = Read(input.Source) } : input with { Destination = Read(input.Destination) };
    }
}
