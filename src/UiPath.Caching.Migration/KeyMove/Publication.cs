namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a publish needs from its capture.</summary>
internal readonly record struct Publication(string Token, string GateSeen, string Cid, string NewNonce, long FenceTtlMilliseconds, long Px, long Tcap, bool OnlyIfAbsent);
