namespace UiPath.Caching;

/// <summary>The previous value and its validators, when available to a conditional refresh generator.</summary>
public readonly struct GeneratorContext<T>
{
    internal GeneratorContext(T? previousValue, string? etag, DateTimeOffset? lastModified, object identity)
    {
        Identity = identity;
        PreviousValue = previousValue;
        ETag = etag;
        LastModified = lastModified;
    }

    /// <summary>Whether a previous value is available, including a cached null.</summary>
    public bool HasPreviousValue => Identity is not null;

    /// <summary>The previous value.</summary>
    public T? PreviousValue { get; }

    /// <summary>The entity tag of the previous value.</summary>
    public string? ETag { get; }

    /// <summary>When the source last modified the previous value.</summary>
    public DateTimeOffset? LastModified { get; }

    internal object? Identity { get; }

    /// <summary>Creates a context with a previous value and optional validators.</summary>
    public static GeneratorContext<T> WithPrevious(T? value, string? etag = null, DateTimeOffset? lastModified = null) =>
        new(value, etag, lastModified, new object());

    /// <summary>Confirms the previous value and preserves its validators.</summary>
    /// <exception cref="InvalidOperationException">There is no previous value.</exception>
    public GeneratorResult<T> NotModified(DateTimeOffset? expiration = null)
    {
        if (!HasPreviousValue)
        {
            throw new InvalidOperationException("There is no previous value to refresh conditionally.");
        }

        return new GeneratorResult<T>(PreviousValue, ETag, LastModified, expiration, Identity);
    }

    /// <summary>Returns a new value with optional validators and expiration.</summary>
    public GeneratorResult<T> Modified(T? value, string? etag = null, DateTimeOffset? lastModified = null, DateTimeOffset? expiration = null) =>
        new(value, etag, lastModified, expiration);
}
