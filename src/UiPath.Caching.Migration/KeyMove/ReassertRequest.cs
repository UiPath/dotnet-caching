namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a reassert of a group's state is asked to do; <paramref name="Rebuild"/> is given only by an operator's rebuild, which names no stage and no caches.</summary>
internal sealed record ReassertRequest(
    string Group,
    string Confirm,
    (string State, string Direction)? Named = null,
    IReadOnlyList<string>? Caches = null,
    ClaimFields? Claim = null,
    SequenceOptions? Sequence = null,
    StateRebuild? Rebuild = null);
