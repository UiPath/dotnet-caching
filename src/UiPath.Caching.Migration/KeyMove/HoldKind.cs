namespace UiPath.Caching.Migration.KeyMove;

internal enum HoldKind
{
    /// <summary>Operator text and recovery reasons, cleared by <c>Resume</c>.</summary>
    Operator,

    /// <summary><c>hold:auto</c>: set by the canary and by a node without the key move token; the leader clears it when the cause is gone.</summary>
    Automatic,
}
