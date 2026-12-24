namespace UiPath.Caching.Migration;

/// <summary>What a router hash cache needs besides its key move traits to run the key move forms: the codec of each side and the key maps.</summary>
internal sealed record KeyMoveHashBinding<T>(IKeyMoveHashCodec<T> InPlace, IKeyMoveHashCodec<T> Standard, Func<string, string> InPlaceKey, Func<string, string> StandardKey, bool NoOrigin, int MaxHashFields)
    where T : class
{
    public KeyMoveOptions Options { get; init; } = new();

    /// <inheritdoc cref="KeyMoveBinding{T}.Durable"/>
    public bool Durable { get; init; }

    /// <inheritdoc cref="KeyMoveBinding{T}.AtMostOnce"/>
    public bool AtMostOnce { get; init; }

    /// <inheritdoc cref="KeyMoveBinding{T}.AcceptRefill"/>
    public bool AcceptRefill { get; init; }

    /// <inheritdoc cref="KeyMoveBinding{T}.HardExpiry"/>
    public bool HardExpiry { get; init; }
}
