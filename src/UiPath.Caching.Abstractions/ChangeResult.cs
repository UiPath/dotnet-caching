namespace UiPath.Caching;

/// <param name="Expiration">When the stored entry leaves storage (<see cref="DateTimeOffset.MaxValue"/> for no TTL), or null when unknown.</param>
public readonly record struct ChangeResult<T>(ChangeOutcome Outcome, T? Current, DateTimeOffset? Expiration = null);
