namespace UiPath.Caching.Migration;

internal readonly record struct AckPublish(bool Applied, SwitchRead State);
