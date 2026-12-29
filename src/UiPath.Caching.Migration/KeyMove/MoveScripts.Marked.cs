namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    internal const string MarkedClearFinishedControlScript = MarkPrologue + ControlReceipt + ClearFinishedControlBody;

    // ARGV 4 the run id of the receipt's generation, which the fence stores and returns with the id of the mark.
    internal const string MarkedFenceExitScript = MarkPrologue + Unreceipted + "{-6} end\nlocal run_id, repl_id = ARGV[4], mark_id\n" + FenceExitBody;

    // Takes the mark off KEYS and the receipt off ARGV, so everything that follows sees the keys and arguments of the form without them.
    private const string MarkPrologue = MarkScripts.Check + "\n" + """
        local mark = KEYS[#KEYS]
        local mark_id, mark_field, mark_token = ARGV[#ARGV - 2], ARGV[#ARGV - 1], ARGV[#ARGV]
        KEYS[#KEYS] = nil
        for _ = 1, 3 do ARGV[#ARGV] = nil end
        """ + "\n";

    private const string Unreceipted = "if not receipted(mark, mark_id, mark_field, mark_token) then return ";

    private const string OwnerReceipt = Unreceipted + "-10 end\n";

    private const string ControlReceipt = Unreceipted + "-6 end\n";

    private const string MarkedDurableScript = MarkPrologue + OwnerReceipt + DurableDeadline + DurableLease + DurableMutation;

    private const string MarkedGatedDurableBody = DurableLease + OwnerReceipt + DurableDeadline + InstanceGateScript + DurableMutation;

    private const string MarkedGatedDurableScript = MarkPrologue + GatePrologue + MarkedGatedDurableBody;

    private const string MarkedBoundDurableControlScript = MarkPrologue + BoundControlCheck + OwnerReceipt + DurableDeadline + DurableLease + DurableMutation;

    private const string MarkedBoundGatedDurableControlScript = MarkPrologue + GatePrologue + BoundControlCheck + MarkedGatedDurableBody;

    private const string MarkedBoundDurableScript = MarkPrologue + BoundPublicationCheck + OwnerReceipt + BoundLease + DurableMutation;

    private const string MarkedCtlSyncScript = MarkPrologue + ControlReceipt + CtlSyncBody;

    private const string MarkedConfirmExitSettleScript = MarkPrologue + ControlReceipt + ConfirmExitSettleBody;

    // The commit begin compares nothing: it only needs a mark, so that the activation after it can be bound.
    private const string MarkPresent = "if not redis.call('HGET', mark, 'g') then return -12 end\n";

    private const string MarkedCommitBeginScript = MarkPrologue + CommitBeginExpectation + MarkPresent + CommitBeginApply;

    private const string MarkedGatedCommitBeginScript =
        MarkPrologue + GatePrologue + CommitBeginExpectation + GatedCommitBeginRepeat + InstanceGateScript + MarkPresent + CommitBeginApply;

    private const string MarkedActivationProbe = """
        if redis.call('HGET', KEYS[2], 'g') then return 1 end
        return 0
        """;

    private static readonly MarkedScript MarkedDurable = new(MarkedDurableScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedGatedDurable = new(MarkedGatedDurableScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedBoundDurableControl = new(MarkedBoundDurableControlScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedBoundGatedDurableControl = new(MarkedBoundGatedDurableControlScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedBoundDurable = new(MarkedBoundDurableScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedCommitBegin = new(MarkedCommitBeginScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedGatedCommitBegin = new(MarkedGatedCommitBeginScript, DurableGenerationUnverified);
    private static readonly MarkedScript MarkedCtlSync = new(MarkedCtlSyncScript, ControlGenerationChanged);
    private static readonly MarkedScript MarkedClearFinishedControl = new(MarkedClearFinishedControlScript, ControlGenerationChanged);
    private static readonly MarkedScript MarkedConfirmExitSettle = new(MarkedConfirmExitSettleScript, ControlGenerationChanged);
    private static readonly MarkedScript MarkedFenceExit = new(MarkedFenceExitScript, ControlGenerationChanged);

    private async Task<RedisResult> SendAsync(ScriptCall call, MarkGuard? guard)
    {
        if (guard is not null)
        {
            await guard.TakeAsync(CancellationToken.None).ConfigureAwait(false);
        }

        return await call.Under(guard).SendAsync(_db).ConfigureAwait(false);
    }
}
