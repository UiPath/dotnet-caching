namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMoveCacheRequirements(
    string Cache,
    bool Durable = false,
    bool NoOrigin = false,
    bool AtMostOnce = false,
    bool HardExpiry = false,
    bool Sets = false,
    bool Streams = false,
    int MaxHashFields = 0);
