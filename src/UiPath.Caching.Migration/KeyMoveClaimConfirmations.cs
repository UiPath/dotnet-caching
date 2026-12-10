namespace UiPath.Caching.Migration;

/// <summary>The exact confirmation texts of the operator's claim commands.</summary>
public static class KeyMoveClaimConfirmations
{
    /// <summary>The text <see cref="IKeyMoveOperations.ReleaseClaimAsync"/> needs.</summary>
    public const string Release = "delete the move claim a stopped or lost move left behind";

    /// <summary>The text <see cref="IKeyMoveOperations.CertifyClaimAsync"/> needs.</summary>
    public const string Certify = "settle the open move claim with the end its records show";
}
