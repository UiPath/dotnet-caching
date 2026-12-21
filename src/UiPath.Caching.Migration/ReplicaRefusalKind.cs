namespace UiPath.Caching.Migration;

/// <summary>Why a server refuses a replica's INFO for good.</summary>
internal enum ReplicaRefusalKind
{
    /// <summary>A permission error (NOPERM, an ACL failure), which permission fixes.</summary>
    Acl,

    /// <summary>A command the server confirms it does not run: unknown, disabled or renamed, which no permission fixes.</summary>
    Disabled,

    /// <summary>Any other lasting refusal, which gives no advice to follow.</summary>
    Other,
}
