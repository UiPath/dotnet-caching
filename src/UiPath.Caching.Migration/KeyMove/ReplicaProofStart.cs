namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The lease term and the time at which a proof of the replicas began.</summary>
internal readonly record struct ReplicaProofStart(long Term, long At);
