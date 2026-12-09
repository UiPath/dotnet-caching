namespace UiPath.Caching;

/// <summary>What the shared tier answered to a noted write sent again.</summary>
internal enum ReplayAnswer
{
    /// <summary>The write landed.</summary>
    Written,

    /// <summary>The tier holds a write that wins, or one that cannot be told from this one's age.</summary>
    Lost,

    /// <summary>The tier already holds exactly this write: an earlier try landed.</summary>
    Same,

    /// <summary>The tier would not store the value, or its life is over: nothing to send.</summary>
    Skipped,

    /// <summary>The send failed, timed out or was refused; the write may be sent again.</summary>
    Failed,

    /// <summary>The frame gate or the stamp is closed at the send, so no frame could be written.</summary>
    Held,
}
