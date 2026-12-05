namespace UiPath.Caching.KeyMove;

internal sealed record InstanceMoveCacheRequirements(
    string Cache,
    bool Durable = false,
    bool NoOrigin = false,
    bool AtMostOnce = false,
    bool HardExpiry = false,
    bool HashFieldsExpire = false,
    bool Sets = false,
    bool Streams = false);
