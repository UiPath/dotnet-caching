namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The proof of the connection a command ran on, and whether INFO said <c>role:master</c> there.</summary>
internal readonly record struct Proven(ConnectionProof Proof, bool IsMaster);
