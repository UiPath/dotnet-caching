namespace UiPath.Caching.Migration.KeyMove;

internal readonly record struct KeyMapping(string? Caller, bool Valid, bool Movable);
