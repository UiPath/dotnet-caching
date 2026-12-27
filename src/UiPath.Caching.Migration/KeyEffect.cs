namespace UiPath.Caching.Migration;

/// <summary>What a command does to the value of its key once it has landed.</summary>
/// <param name="Deadline">The end of the value it stores; null when it stores none.</param>
/// <param name="KeepsValue">It changes the lifetime only.</param>
internal readonly record struct KeyEffect(DateTimeOffset? Deadline, bool KeepsValue = false)
{
    public static KeyEffect Removes => default;

    public static KeyEffect Refreshes => new(null, KeepsValue: true);

    public static implicit operator KeyEffect(DateTimeOffset deadline) => new(deadline);
}
