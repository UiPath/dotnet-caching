namespace UiPath.Caching.Migration.KeyMove;

internal sealed record StandardKeyBinding(
    object Identity,
    object Parts,
    string? Version,
    Func<string, (string? Caller, object? Parts)> Parse,
    Func<object, string?> OtherVersion,
    Func<string, bool> IsInKeyspace,
    string? UnversionedPrefix)
{
    public Func<object>? CurrentParts { get; init; }
}
