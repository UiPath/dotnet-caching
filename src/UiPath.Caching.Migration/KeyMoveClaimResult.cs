namespace UiPath.Caching.Migration;

/// <summary>How an operator's claim command ended.</summary>
public enum KeyMoveClaimResult
{
    /// <summary>Redis did not show whether the write applied; read the field again with <see cref="IKeyMoveOperations.ReadClaimAsync"/>.</summary>
    Unknown,

    /// <summary>The claim field was removed or settled.</summary>
    Done,

    /// <summary>The claim field was settled, but no replica confirmed the write, so a failover may undo it; read the field again later.</summary>
    DoneNotReplicated,

    /// <summary>The field no longer holds the expected value; read it again and retry with the value it holds.</summary>
    Changed,

    /// <summary>The group's move ended, so the claim is settled instead: call <see cref="IKeyMoveOperations.CertifyClaimAsync"/> with the same expected value.</summary>
    NeedsCertify,

    /// <summary>Nothing durable in Redis shows how the group's move ended yet: wait until its leader finishes the step it is on, then retry, or release a claim whose move shows no end at all.</summary>
    NoEvidence,

    /// <summary>The command does not apply to the claim as it stands, for example while its move is still open on the source or the state moved while the command ran.</summary>
    Refused,
}
