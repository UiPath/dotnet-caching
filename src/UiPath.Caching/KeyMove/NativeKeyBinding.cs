namespace UiPath.Caching.KeyMove;

internal sealed record NativeKeyBinding(
    object Identity,
    object Parts,
    string? Version,
    Func<string, (string? Caller, object? Parts)> Parse,
    Func<object, bool> IsOtherVersion,
    Func<string, bool> IsInKeyspace,
    string? UnversionedPrefix);
