namespace UiPath.Caching.Migration;

/// <summary>One of the two Redis instances of an instance move.</summary>
public enum KeyMoveInstance
{
    /// <summary>The instance the keys move from.</summary>
    Source,

    /// <summary>The instance the keys move to.</summary>
    Destination,
}
