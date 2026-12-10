namespace UiPath.Caching;

/// <summary>The policy a note is sent under, and the hold on its group; the note ends unsent when the policy no longer frames.</summary>
internal readonly record struct WriteHold(CachePolicy? Policy, IDisposable? Hold);
