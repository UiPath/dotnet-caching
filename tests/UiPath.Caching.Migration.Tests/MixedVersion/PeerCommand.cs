namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal sealed record PeerCommand(string Operation, string Key = "", string? Value = null, long Ticks = 0);

internal sealed record PeerReply(string? Value = null);
