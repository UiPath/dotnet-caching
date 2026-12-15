using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    private const string OtherToken = "fedcba9876543210fedcba9876543210";

    [Theory]
    [InlineData("no_claim", false, true)]
    [InlineData("no_claim", true, true)]
    [InlineData("own_pend_of_an_earlier_pass", false, true)]
    [InlineData("own_pend_with_the_target", true, true)]
    [InlineData("pend_of_another_token", false, false)]
    [InlineData("pend_of_another_token", true, false)]
    public async Task The_start_gate_takes_the_groups_own_pend_as_its_own(string claims, bool targeted, bool allowed)
    {
        var input = Ready();
        var prior = input.Start.State with { Direction = "none" };
        var stored = StoredToken(claims, targeted);
        if (stored is not null)
        {
            prior = prior with { Values = new Dictionary<string, string>(prior.Values ?? new Dictionary<string, string>()) { [StateFields.PendToken] = stored } };
        }

        var target = targeted ? TwoServerKit.Target(prior) with { Claim = TargetToken(claims) } : null;
        var pend = $"pend|{OwnToken}|inst|";
        input = WithViews(input with { Start = input.Start with { State = prior } });
        if (claims != "no_claim")
        {
            input = input with
            {
                Source = input.Source with { ReadClaim = _ => Claim(("rt:" + Group, ClosedClaim), ("im:" + Group, pend)) },
                Destination = input.Destination with { ReadClaim = _ => Claim(("imd:" + Group, pend)) },
            };
        }

        var decision = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct, target);

        if (allowed)
        {
            decision.Failures.Should().BeEmpty();
            (decision.Approval is not null).Should().Be(targeted, "only a gate with a target binds an approval");
            StageDriver.Accepts(decision, bound: false).Should().BeTrue("the check before the claim binds nothing");
            StageDriver.Accepts(decision, bound: true).Should().Be(targeted);
        }
        else
        {
            decision.Failures.Should().ContainSingle().Which.Should().Be(new GateFailure("instance.prior_move", "closed_swept_claims_required"));
        }
    }

    [Theory]
    [InlineData("none", null)]
    [InlineData("receiving_stream", null)]
    [InlineData("own_slot_control", null)]
    [InlineData("own_enrollment", null)]
    [InlineData("router_record", null)]
    [InlineData("other_stream", "standard_keys:1")]
    [InlineData("other_groups_slot_control", "standard_keys:1")]
    [InlineData("other_groups_enrollment", "standard_keys:1")]
    [InlineData("foreign_key", "standard_keys:1")]
    public void The_start_counts_the_routers_own_destination_records_as_the_groups_own(string record, string? refused)
    {
        var empty = new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []);
        var destination = record switch
        {
            "receiving_stream" => empty with { Streams = 1, ReceivingStreams = 1 },
            "own_slot_control" => empty with { Classes = Classes((InstanceKeyClass.SlotControl, 1)), SlotControlsByGroup = new Dictionary<string, long> { [Group] = 1 } },
            "own_enrollment" => empty with { Classes = Classes((InstanceKeyClass.Control, 2)), AdmissionControlsByGroup = new Dictionary<string, long> { [Group] = 2 } },
            "router_record" => empty with { Classes = Classes((InstanceKeyClass.RouterRecord, 2)) },
            "other_stream" => empty with { Streams = 1 },
            "other_groups_slot_control" => empty with { Classes = Classes((InstanceKeyClass.SlotControl, 1)), SlotControlsByGroup = new Dictionary<string, long> { ["other"] = 1 } },
            "other_groups_enrollment" => empty with { Classes = Classes((InstanceKeyClass.Control, 1)), AdmissionControlsByGroup = new Dictionary<string, long> { ["other"] = 1 } },
            "foreign_key" => empty with { Classes = Classes((InstanceKeyClass.ForeignSource, 1)) },
            _ => empty,
        };

        (InstanceMoveGates.DestinationNotEmpty(destination, Group, allowStreams: true)?.Reason).Should().Be(refused);
    }

    [Theory]
    [InlineData(1, null)]
    [InlineData(0, "standard_keys:1")]
    public async Task The_start_gate_passes_a_destination_whose_only_stream_is_the_groups_own_broadcast_stream(long receiving, string? refused)
    {
        var input = WithDestination(Ready(), Inventory() with { Streams = 1, ReceivingStreams = receiving });

        var failures = await CheckAsync(input);

        (failures.SingleOrDefault(failure => failure.Gate == "instance.destination_empty")?.Reason).Should().Be(refused);
        (failures.Count == 0).Should().Be(refused is null);
    }

    private static string? StoredToken(string claims, bool targeted) => (claims, targeted) switch
    {
        ("own_pend_of_an_earlier_pass", _) => OwnToken,
        ("pend_of_another_token", false) => OtherToken,
        _ => null,
    };

    private static string TargetToken(string claims) => claims == "pend_of_another_token" ? OtherToken : OwnToken;

    private static Dictionary<InstanceKeyClass, long> Classes(params (InstanceKeyClass Class, long Count)[] counts) => counts.ToDictionary(c => c.Class, c => c.Count);
}
