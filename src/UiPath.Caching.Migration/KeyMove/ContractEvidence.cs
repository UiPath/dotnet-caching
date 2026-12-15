namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Data-side evidence needed to check an uncertain effect after a leader or process changes.</summary>
internal sealed record ContractEvidence(
    string Token,
    byte[] Data,
    byte[] Tokens,
    byte[]? Value,
    byte[]? PeerData,
    string? Reason = null,
    byte[]? Prior = null,
    bool HasPrior = false,
    long RetryMilliseconds = MoveScripts.DefaultCheckedTokenLifetime);
