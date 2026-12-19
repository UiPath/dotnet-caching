namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A completed source canary pass for one copied identity, with the server generations it ran against and when it finished, by wall clock and monotonic timestamp.</summary>
internal sealed record InstanceCanaryEvidence(string Group, string StateIdentity, string AllowedSignature, DrainReport Report, GenerationPair Generations, DateTimeOffset CompletedAt, long CompletedTimestamp);
