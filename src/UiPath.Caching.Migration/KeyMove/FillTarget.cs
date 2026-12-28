namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The key a generated value goes to in a two-copy state, and what the read before its generator saw.</summary>
internal readonly record struct FillTarget(string Group, string Logical, InstanceMoveCacheRequirements Cache, StateRecord Adopted, FillEvidence Evidence);
