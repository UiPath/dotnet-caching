namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The failover evidence one build of the node's services proves with, as the leader checks it before it works on a group.</summary>
internal sealed record WiredEvidence(EvidenceMode Mode, bool Simple, bool OneSlot)
{
    private const string Unanswered = "server_unanswered";

    public StartEvidence Start => new(Simple, Unsettled, OneSlot);

    // A node that keeps the strong mode for another group's move cannot start one that its servers do not carry.
    private string? Unsettled => Simple ? null : Mode.StrongGiven switch
    {
        true => null,
        false => EvidenceMode.LostHold,
        null => Unanswered,
    };

    /// <summary><paramref name="target"/> with the mode of this build in the state, so that every node that reads it uses the same one.</summary>
    public static StateTarget Bind(StateTarget target, bool simple, StateRecord? stored)
    {
        if (simple)
        {
            return target with { Set = [.. target.Set ?? [], (StateFields.FailoverEvidence, StateFields.SimpleEvidence)] };
        }

        return stored?.Field(StateFields.FailoverEvidence) is { Length: > 0 } ? target with { Clear = [.. target.Clear ?? [], StateFields.FailoverEvidence] } : target;
    }

    public EvidenceVerdict Judge(StateRecord state) => Mode.Judge(state, Simple);
}
