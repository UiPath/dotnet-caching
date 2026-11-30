namespace UiPath.Caching;

/// <summary>The value, expiration and validators returned by a conditional refresh generator.</summary>
public readonly struct GeneratorResult<T>
{
    internal GeneratorResult(T? value, string? etag, DateTimeOffset? lastModified, DateTimeOffset? expiration, object? confirmed = null)
    {
        Value = value;
        ETag = etag;
        LastModified = lastModified;
        Expiration = expiration;
        Confirmed = confirmed;
    }

    /// <summary>The new or confirmed value.</summary>
    public T? Value { get; }

    /// <summary>When the value expires, or null to use the cache policy.</summary>
    public DateTimeOffset? Expiration { get; }

    /// <summary>The entity tag of the value.</summary>
    public string? ETag { get; }

    /// <summary>When the source last modified the value.</summary>
    public DateTimeOffset? LastModified { get; }

    /// <summary>Whether the generator confirmed the previous value.</summary>
    public bool IsNotModified => Confirmed is not null;

    /// <inheritdoc cref="GeneratedValue{T}.SkipFailSafe"/>
    public bool SkipFailSafe { get; init; }

    /// <summary>The identity of the context the generator confirmed.</summary>
    internal object? Confirmed { get; }

    /// <summary>Checks a confirmation against the context supplied to the generator and returns this result.</summary>
    /// <exception cref="InvalidOperationException">The confirmation came from a different context.</exception>
    public GeneratorResult<T> ValidateContext(GeneratorContext<T> context)
    {
        if (Confirmed is not null && !ReferenceEquals(Confirmed, context.Identity))
        {
            throw new InvalidGeneratorResultException();
        }

        return this;
    }

    internal GeneratedValue<T> ToGenerated() => new(Value, Expiration) { SkipFailSafe = SkipFailSafe };
}
