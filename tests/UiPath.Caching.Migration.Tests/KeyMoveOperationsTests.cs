using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

// What the operator's status says for a stored state, the confirm texts, and when the operations are registered.
public class KeyMoveOperationsTests
{
    [Theory]
    [InlineData(KeyMoveStates.Off, KeyMoveStage.Off)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStage.Preparing)]
    [InlineData(KeyMoveStates.Switching, KeyMoveStage.Switching)]
    [InlineData(KeyMoveStates.Copying, KeyMoveStage.Copying)]
    [InlineData(KeyMoveStates.Copied, KeyMoveStage.Copied)]
    [InlineData(KeyMoveStates.Done, KeyMoveStage.Done)]
    [InlineData("", KeyMoveStage.Off)]
    public void Each_stored_state_is_one_stage(string state, KeyMoveStage stage) =>
        KeyMoveOperations.StatusOf("g", State(state, "fwd")).Stage.Should().Be(stage);

    [Fact]
    public void The_status_carries_the_direction_the_holds_the_valid_approvals_the_residue_and_the_wait()
    {
        var bare = State(KeyMoveStates.Copied, "rev", residue: new Dictionary<string, long> { ["a"] = 3 });
        var at = new DateTimeOffset(2026, 11, 25, 10, 0, 0, TimeSpan.Zero);
        var values = new Dictionary<string, string>
        {
            [StateFields.ApprovalPrefix + ApprovalKinds.ForceReverse] = new Approval(ApprovalKinds.ForceReverse, bare.Identity, string.Empty, "op", "ok").Encode(),
            [StateFields.ApprovalPrefix + "start"] = new Approval("start", bare.Identity, string.Empty, "op", "ok").Encode(),
            [StateFields.Blocked] = "stage_pending:release_inventory_pending\nhold:operator",
            [StateFields.BlockedAt] = at.ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture),
        };
        var state = bare with { HoldOp = "maintenance", HoldAuto = "canary", Values = values, FieldNames = [.. values.Keys] };

        var status = KeyMoveOperations.StatusOf("g", state);

        status.Should().BeEquivalentTo(new KeyMoveStatus(
            "g",
            KeyMoveStage.Copied,
            true,
            true,
            "maintenance",
            "canary",
            [ApprovalKinds.ForceReverse],
            new Dictionary<string, long> { ["a"] = 3 },
            ["stage_pending:release_inventory_pending", "hold:operator"],
            at));
    }

    [Fact]
    public void The_status_lists_a_stored_approval_of_a_stream_by_its_kind()
    {
        var bare = State(KeyMoveStates.Copied, "fwd");
        var values = new Dictionary<string, string>
        {
            [$"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamGroupAbandon}:6:orders/urn:a"] = new Approval(ApprovalKinds.StreamGroupAbandon, bare.Identity, "1-0", "op", "ok").Encode(),
            [$"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamGroupAbandon}:6:orders/urn:b"] = new Approval(ApprovalKinds.StreamGroupAbandon, bare.Identity, "1-0", "op", "ok").Encode(),
            [$"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}:orders"] = new Approval(ApprovalKinds.StreamDrainDiscard, bare.Identity, "1:1:1-0", "op", "ok").Encode(),
            [$"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamDrainDiscard}:other"] = new Approval(ApprovalKinds.StreamDrainDiscard, "9:other", "1:1:1-0", "op", "ok").Encode(),
        };

        var status = KeyMoveOperations.StatusOf("g", bare with { Values = values, FieldNames = [.. values.Keys] });

        status.Approvals.Should().Equal(ApprovalKinds.StreamDrainDiscard, ApprovalKinds.StreamGroupAbandon);
    }

    [Fact]
    public void The_status_leaves_out_an_abandonment_of_a_stream_that_is_marked_drained()
    {
        var bare = State(KeyMoveStates.Copied, "fwd");
        var values = new Dictionary<string, string>
        {
            [$"{StateFields.ApprovalPrefix}{ApprovalKinds.StreamGroupAbandon}:6:orders/urn:a"] = new Approval(ApprovalKinds.StreamGroupAbandon, bare.Identity, "1-0", "op", "ok").Encode(),
            [MoveScripts.DrainMarkField("orders", DrainSides.Old)] = $"7:fwd:{DrainSides.Old}:0",
        };

        var status = KeyMoveOperations.StatusOf("g", bare with { MoveId = 7, Values = values, FieldNames = [.. values.Keys] });

        status.Approvals.Should().BeEmpty();
    }

    [Fact]
    public void A_state_with_no_wait_holds_or_approvals_shows_none()
    {
        var values = new Dictionary<string, string> { [StateFields.BlockedAt] = "123" };
        var status = KeyMoveOperations.StatusOf("g", State(KeyMoveStates.Preparing, "fwd") with { Values = values });

        status.Should().Match<KeyMoveStatus>(s => !s.Reverse && s.OperatorHold == null && s.AutomaticHold == null && s.Approvals.Count == 0 && s.Residue.Count == 0 && s.BlockingGates.Count == 0);
        status.BlockedSince.Should().BeNull("a time without reasons is no wait");
    }

    [Fact]
    public void A_kind_that_goes_past_a_check_names_its_exact_text_and_the_others_take_free_text()
    {
        KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceReverse).Should().Be(ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse]);
        KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.Abandon).Should().Be(ApprovalKinds.ConfirmTexts[ApprovalKinds.Abandon]);
        KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove).Should().Be(ApprovalKinds.EnableInstanceMoveConfirmation);
        KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceInitialize).Should().Be(ApprovalKinds.ForceInitConfirmation);
        KeyMoveApprovalKinds.ConfirmTextOf("invented").Should().BeNull();
    }

    [Fact]
    public void Every_kind_of_the_public_list_is_a_kind_the_move_takes()
    {
        var kinds = typeof(KeyMoveApprovalKinds).GetFields().Select(f => (string)f.GetRawConstantValue()!).ToArray();

        kinds.Should().BeEquivalentTo(ApprovalKinds.ForceReverse, ApprovalKinds.Abandon, ApprovalKinds.DrainDiscard, ApprovalKinds.EnableInstanceMove, ApprovalKinds.ForceInit, ApprovalKinds.RebuildState, ApprovalKinds.UnconfirmedWrites, ApprovalKinds.StreamGroupAbandon, ApprovalKinds.StreamDrainDiscard);
    }

    [Theory]
    [InlineData("Done", KeyMoveClaimResult.Done)]
    [InlineData("DoneUnconfirmed", KeyMoveClaimResult.DoneNotReplicated)]
    [InlineData("Live", KeyMoveClaimResult.Refused)]
    [InlineData("NotRemovable", KeyMoveClaimResult.Refused)]
    [InlineData("Changed", KeyMoveClaimResult.Changed)]
    [InlineData("NeedsCertify", KeyMoveClaimResult.NeedsCertify)]
    [InlineData("NoEvidence", KeyMoveClaimResult.NoEvidence)]
    [InlineData("Refused", KeyMoveClaimResult.Refused)]
    [InlineData("Unknown", KeyMoveClaimResult.Unknown)]
    public void Each_claim_command_outcome_maps_to_its_public_result(string outcome, KeyMoveClaimResult result) =>
        KeyMoveOperations.ResultOf(Enum.Parse<ClaimCommandOutcome>(outcome)).Should().Be(result);

    [Fact]
    public void The_default_claim_result_is_not_a_success() => default(KeyMoveClaimResult).Should().Be(KeyMoveClaimResult.Unknown);

    [Fact]
    public void Without_UseKeyMove_the_operations_are_not_registered()
    {
        var services = new ServiceCollection().AddLogging();
        services.AddCachingRouter(new ConfigurationBuilder().Build(), router => router
            .UseLibraryWhen(_ => false)
            .Add(new RouterCacheRegistration<string> { Name = "items", Group = "g", Source = new NoSource(), RedisKey = key => key }));

        services.Should().NotContain(d => d.ServiceType == typeof(IKeyMoveOperations));
    }

    private static StateRecord State(string state, string direction, IReadOnlyDictionary<string, long>? residue = null) =>
        new(state, direction, 7, "id7", true, 0, string.Empty, null, "a", "cs", string.Empty, string.Empty, string.Empty, string.Empty, Residue: residue);

    private sealed class NoSource : ISourceCache<string>
    {
        public ValueTask<SourceRead<string>> GetAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> SetAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<AddResult> TryAddAsync(string key, string value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
