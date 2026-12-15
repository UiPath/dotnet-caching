namespace UiPath.Caching.Migration.KeyMove;

internal sealed record AckedIdentity(long Ep, string Id, string State, string Direction);
