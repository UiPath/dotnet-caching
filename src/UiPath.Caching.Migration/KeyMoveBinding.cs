namespace UiPath.Caching.Migration;

/// <summary>What a router cache needs besides its key move traits to run the key move forms: the codec of each side and the key maps.</summary>
internal sealed record KeyMoveBinding<T>(IKeyMoveCodec<T> InPlace, IKeyMoveCodec<T> Standard, Func<string, string> InPlaceKey, Func<string, string> StandardKey, bool NoOrigin)
    where T : class
{
    public KeyMoveOptions Options { get; init; } = new();

    /// <summary>The cache's writes are followed by a replica wait, which a no-origin or at-most-once cache needs to move.</summary>
    public bool Durable { get; init; }

    /// <summary>The cache holds claims that two creators must not both win; it is also <see cref="NoOrigin"/>.</summary>
    public bool AtMostOnce { get; init; }

    /// <summary>The cache's entries must not outlive their expiry, which a copy cannot promise.</summary>
    public bool HardExpiry { get; init; }
}
