using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The control records are committed and the state is not. Each advert comes from the monitor and the tokens of a node, never from a fleet that acknowledges by itself.
public sealed partial class InstanceMoveGateTests
{
    private const int LoweredFlag = 0;

    private static readonly StageDriverOptions ConfirmedClose = CloseOptions with { CloseConfirm = TimeSpan.FromSeconds(1) };

    public static TheoryData<string> GatedSteps => ["X1", "X2", "X3", "X3o", "X5"];

    public static TheoryData<string, string> NodesThatAreNotReady
    {
        get
        {
            var cases = new TheoryData<string, string> { { "X1", "library_not_removed" } };
            foreach (var step in new[] { "X1", "X2", "X3", "X3o", "X5" })
            {
                foreach (var fault in new[] { "stale", "another_identity", "no_identity", "old_library", "bypasses" })
                {
                    cases.Add(step, fault);
                }
            }

            return cases;
        }
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task The_nodes_of_a_half_committed_step_let_a_leader_complete_it(string step)
    {
        var stuck = await StuckStep.CreateAsync(step, StageFlagOf(step));

        var decision = await stuck.RecheckAsync(committed: false);

        decision.Failures.Should().BeEmpty();
        decision.Approval!.Matches(Group, stuck.Pending).Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task A_step_past_its_commit_marker_completes_whatever_the_flag_shows(string step)
    {
        var stuck = await StuckStep.CreateAsync(step, LoweredFlag);

        (await stuck.RecheckAsync(committed: false)).Failures.Should().NotBeEmpty("the flag still decides before the commit marker");

        var decision = await stuck.RecheckAsync(committed: true);

        decision.Failures.Should().BeEmpty();
        decision.Approval!.Matches(Group, stuck.Pending).Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(NodesThatAreNotReady))]
    public async Task A_step_past_its_commit_marker_still_waits_for_a_node_that_is_not_ready(string step, string fault)
    {
        var stuck = await StuckStep.CreateAsync(step, StageFlagOf(step));
        await stuck.BreakAsync(fault);

        var decision = await stuck.RecheckAsync(committed: true);

        decision.Approval.Should().BeNull();
        decision.Failures.Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_node_of_a_key_move_still_withdraws_its_acknowledgement_on_a_commit_mismatch()
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing);
        var pending = ToPending(prior, TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 });
        var node = new Node("n1", new ManualTimeProvider(), instanceMove: false);
        await node.AcknowledgeAsync(prior);
        node.Monitor.AckedFor(Group).Should().NotBeNull();

        // A key move reads the control records only while its state is not in place.
        await node.ReadHalfCommittedAsync(null);
        await node.ReadHalfCommittedAsync(pending);

        node.Monitor.RulesFor(Group).Alerts.Should().Contain("commit_mismatch");
        node.Monitor.AckedFor(Group).Should().BeNull();
    }

    [Theory]
    [InlineData("regressed")]
    [InlineData("other_id")]
    public async Task A_node_of_an_instance_move_still_withdraws_its_acknowledgement_for_every_other_reason(string reason)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing);
        var pending = ToPending(prior, TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 });
        var node = new Node("n1", new ManualTimeProvider(), instanceMove: true);
        await node.AcknowledgeAsync(prior);
        await node.ReadHalfCommittedAsync(pending);
        node.Monitor.AckedFor(Group).Should().Be(new AckedIdentity(prior.Ep, prior.Id, prior.State, prior.Direction));
        node.Monitor.RulesFor(Group).Writes.Should().Be(WriteRule.FailClosed);

        await node.ReadHalfCommittedAsync(reason == "regressed" ? prior with { Ep = prior.Ep - 1, Id = "older" } : pending, sampleId: reason == "other_id" ? "other" : null);

        node.Monitor.AckedFor(Group).Should().BeNull();
    }

    [Fact]
    public async Task A_node_of_an_instance_move_still_withdraws_its_acknowledgement_of_a_populated_state_it_stopped_reading()
    {
        var time = new ManualTimeProvider();
        var node = new Node("n1", time, instanceMove: true);
        await node.AcknowledgeAsync(PlannerKit.State(KeyMoveStates.Copied, nPop: 1));
        node.Monitor.AckedFor(Group).Should().NotBeNull();

        time.Advance(TimeSpan.FromMinutes(5));

        node.Monitor.AckedFor(Group).Should().BeNull();
    }

    private static int StageFlagOf(string step) => step == "X5" ? 5 : 3;

    private static (StateRecord Prior, StateTarget Target) TransitionOf(string step)
    {
        var (from, to, population) = step switch
        {
            "X1" => (KeyMoveStates.Off, KeyMoveStates.Preparing, 0),
            "X2" => (KeyMoveStates.Preparing, KeyMoveStates.Switching, 0),
            "X3" => (KeyMoveStates.Switching, KeyMoveStates.Copying, 1),
            "X3o" => (KeyMoveStates.Preparing, KeyMoveStates.Copying, 1),
            _ => (KeyMoveStates.Copied, KeyMoveStates.Done, 1),
        };
        var prior = from switch
        {
            KeyMoveStates.Off => PlannerKit.State() with { Direction = "none" },
            KeyMoveStates.Copied => PlannerKit.State(from, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 }).With((StateFields.CopiedAt, "1")),
            _ => PlannerKit.State(from, claim: OwnToken),
        };
        return (prior, TwoServerKit.Target(prior, to) with { NPop = population });
    }

    /// <summary>A node of the group with its own monitor, gate, flag poll and advert tokens.</summary>
    private sealed class Node
    {
        private readonly FakeStateReader _reader = new();
        private readonly EpochGate _gate = new();
        private readonly GroupRegistration _registration;
        private readonly StageFlagPoller _flags;
        private readonly AckCoordinator _acks;
        private readonly string _name;

        public Node(string name, TimeProvider time, bool instanceMove, int flag = 3)
        {
            _name = name;
            _registration = new GroupRegistration(Group, false, true, InstanceMove: instanceMove);
            Monitor = new GroupStateMonitor(_reader, new KeyMoveStateOptions(), time);
            Monitor.Register([_registration]);
            _flags = new StageFlagPoller(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(flag)), _ => true, new KeyMoveStateOptions(), time);
            _acks = new AckCoordinator(Monitor, _gate, new StageDriverOptions(), time);
        }

        public GroupStateMonitor Monitor { get; }

        /// <summary>The node runs a build without the move, so its advert carries none of the move's tokens.</summary>
        public bool OldLibrary { get; set; }

        /// <summary>The application of the node still registers its earlier library.</summary>
        public bool LibraryNotRemoved { get; set; }

        public bool Bypasses { get; set; }

        public TimeSpan Age { get; set; }

        public async Task AcknowledgeAsync(StateRecord state)
        {
            _reader.State = state;
            _reader.Sample = SampleOf(state);
            await StepAsync();
        }

        public Task ReadHalfCommittedAsync(StateRecord? pending, string? sampleId = null)
        {
            _reader.State = pending;
            _reader.Sample = pending is null ? null : SampleOf(pending) with { Id = sampleId ?? pending.Id };
            return StepAsync();
        }

        public NodeAdvert Advert()
        {
            var tokens = new List<string> { $"cut={Group}" };
            if (OldLibrary)
            {
                return new NodeAdvert(_name, Age, tokens);
            }

            new KeyMoveAdvertTokens([_registration], _ => ["a"], _flags, Monitor, _gate, Monitor).AddTo(tokens, _ => true);
            new InstanceEvidenceTokens(new InstanceMoveRegistrationEvidence(UsesLibraryOnly: !LibraryNotRemoved, IndependentSlots: true), [Group], Monitor.RulesFor, _ => true).AddTo(tokens);
            if (Bypasses)
            {
                tokens.Add(NodeAdvert.Bypass);
            }

            return new NodeAdvert(_name, Age, tokens);
        }

        private static ControlSample SampleOf(StateRecord state) => new(state.Ep, state.Id, state.State, state.Direction, Durable: true, NPop: state.NPop, SrcHome: true, SrcDurable: true);

        private async Task StepAsync()
        {
            await _flags.StepAsync(Group, Ct);
            await Monitor.StepAsync(Group, Ct);
            _acks.Tick(Group);
        }
    }

    /// <summary>Two nodes that acknowledged the state a gated step left, and then read that step with its control records committed and its state not.</summary>
    private sealed class StuckStep
    {
        private readonly InstanceMoveGateInput _input;
        private readonly int _flag;
        private Node[] _nodes;

        private StuckStep(StateRecord prior, StateRecord pending, InstanceMoveGateInput input, int flag, Node[] nodes)
        {
            Prior = prior;
            Pending = pending;
            _flag = flag;
            _nodes = nodes;
            _input = input with
            {
                ReadPlainWritesDrained = _ => Task.FromResult(InstanceGateInputs.Acknowledged(Adverts(), Group, pending, ConfirmedClose.AdvertFresh)),
                Source = input.Source with { ReadView = (_, _) => View(null) },
                Destination = input.Destination with { ReadView = (_, _) => View(pending), ReadState = (group, _) => Task.FromResult(group == Group ? pending : null) },
            };
        }

        public StateRecord Prior { get; }

        public StateRecord Pending { get; }

        public static async Task<StuckStep> CreateAsync(string step, int flag)
        {
            var (prior, target) = TransitionOf(step);
            var pending = ToPending(prior, target);
            var input = Ready();
            input = input with
            {
                Start = input.Start with { State = prior, Facts = new FakeGroupFacts { NoOrigin = step is "X2" or "X3" } },
                ReadCanary = (_, _, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(prior, input.Time.GetUtcNow(), input.Time)),
            };
            var nodes = new[] { new Node("n1", input.Time, true, flag), new Node("n2", input.Time, true, flag) };
            foreach (var node in nodes)
            {
                await node.AcknowledgeAsync(prior);
                await node.ReadHalfCommittedAsync(pending);
                node.Monitor.RulesFor(Group).Alerts.Should().Contain("commit_mismatch");
            }

            return new StuckStep(prior, pending, step == "X1" ? input : WithOwnClaims(input), flag, nodes);
        }

        public async Task BreakAsync(string fault)
        {
            switch (fault)
            {
                case "stale":
                    _nodes[1].Age = ConfirmedClose.AdvertFresh + TimeSpan.FromSeconds(1);
                    break;
                case "old_library":
                    _nodes[1].OldLibrary = true;
                    break;
                case "library_not_removed":
                    _nodes[1].LibraryNotRemoved = true;
                    break;
                case "bypasses":
                    _nodes[1].Bypasses = true;
                    break;
                default:
                    // A node that started late knows no durable state, or one that a lost write left behind.
                    _nodes = [_nodes[0], new Node("n2", _input.Time, true, _flag)];
                    if (fault == "another_identity")
                    {
                        await _nodes[1].AcknowledgeAsync(Prior with { Ep = Prior.Ep - 1, Id = "older" });
                    }

                    await _nodes[1].ReadHalfCommittedAsync(Pending);
                    break;
            }
        }

        public Task<InstanceGateDecision> RecheckAsync(bool committed)
        {
            var adverts = Adverts();
            var fresh = adverts.Where(advert => advert.Age <= ConfirmedClose.AdvertFresh).ToArray();
            var input = _input with { Start = _input.Start with { Advertised = adverts, Fresh = fresh } };
            return RecoverAsync(input, committed ? Pending.With((StateFields.CommitBegun, Pending.Id)) : Pending, ConfirmedClose);
        }

        private NodeAdvert[] Adverts() => [.. _nodes.Select(node => node.Advert())];

        private Task<InstanceSideView> View(StateRecord? state) => Task.FromResult(new InstanceSideView(state, Adverts(), _input.Start.ViewStable) { Flag = PlannerKit.Verdict(_flag, confirmed: _flag == 5 ? TimeSpan.FromHours(1) : TimeSpan.Zero) });
    }
}
