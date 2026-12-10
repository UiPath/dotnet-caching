namespace UiPath.Caching.Redis;

/// <summary>Set by the router only: a write whose policy <paramref name="When"/> accepts is framed and stamped, and its removal leaves a stamped tombstone that lives <paramref name="RemovalGrace"/>. Every other write is as it was, so a value the source application reads is never framed.</summary>
internal sealed record LibraryFrameRule(Func<CachePolicy?, bool> When, TimeSpan RemovalGrace);
