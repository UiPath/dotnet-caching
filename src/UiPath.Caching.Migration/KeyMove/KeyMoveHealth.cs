namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The verdict of an <see cref="IKeyMoveHealthSource"/>: a state and the reason for it.</summary>
/// <remarks>Creates a verdict; <paramref name="reason"/> names the signal behind the state, or is empty.</remarks>
internal sealed class KeyMoveHealth(KeyMoveHealthState state, string reason)
{
    /// <summary>How much load the mover may put on Redis.</summary>
    public KeyMoveHealthState State { get; } = state;

    /// <summary>Whether some nodes refused the read (admin mode and scripts) and the verdict covers only the others.</summary>
    public bool PartialRefusal { get; init; }

    /// <summary>The replica whose INFO the server refuses and what it said, when that is the refusal; null for a refusal of admin mode.</summary>
    public ReplicaRefusal? Replica { get; init; }

    /// <summary>A short text for logs and alerts, never for a decision.</summary>
    public string Reason { get; } = reason ?? throw new ArgumentNullException(nameof(reason));
}
