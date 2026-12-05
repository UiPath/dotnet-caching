namespace UiPath.Caching.KeyMove;

/// <summary>A completed source canary pass for one copied identity, with the server generations it ran against and when it finished.</summary>
internal sealed record InstanceCanaryEvidence(string Group, string StateIdentity, DrainReport Report, GenerationPair Generations, DateTimeOffset CompletedAt);
