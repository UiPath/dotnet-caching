using System.Collections;
using System.Collections.ObjectModel;
using System.Globalization;

namespace UiPath.Caching;

internal class EntryValidators : IDictionary<string, string?>
{
    public const string ETagKey = "etag";
    public const string LastModifiedKey = "last-modified";

    private static readonly ReadOnlyCollection<string> NoKeys = new([]);
    private static readonly ReadOnlyCollection<string> ETagKeys = new([ETagKey]);
    private static readonly ReadOnlyCollection<string> LastModifiedKeys = new([LastModifiedKey]);
    private static readonly ReadOnlyCollection<string> BothKeys = new([ETagKey, LastModifiedKey]);

    private EntryValidators(string? etag, DateTimeOffset? lastModified, TimeSpan? lifetime)
    {
        ETag = etag;
        LastModified = lastModified;
        Lifetime = lifetime;
    }

    public string? ETag { get; }

    public DateTimeOffset? LastModified { get; }

    public TimeSpan? Lifetime { get; }

    /// <summary>The metadata an entry holding these validators shows: none without validators.</summary>
    public virtual IDictionary<string, string?>? Shown => Count == 0 ? null : this;

    public int Count => (ETag is null ? 0 : 1) + (LastModified is null ? 0 : 1);

    public bool IsReadOnly => true;

    public ICollection<string> Keys => (ETag is not null, LastModified.HasValue) switch
    {
        (true, true) => BothKeys,
        (true, false) => ETagKeys,
        (false, true) => LastModifiedKeys,
        _ => NoKeys,
    };

#pragma warning disable IDE0028 // The fix copies into a List; Values is a live view.
    public ICollection<string?> Values => new ValueView(this);
#pragma warning restore IDE0028

    public string? this[string key]
    {
        get => TryGetValue(key, out var value) ? value : throw new KeyNotFoundException();
        set => throw new NotSupportedException();
    }

    public static EntryValidators? From(string? etag, DateTimeOffset? lastModified, TimeSpan? lifetime = null) =>
        etag is null && lastModified is null && lifetime is null ? null : new EntryValidators(etag, lastModified, lifetime);

    public static EntryValidators? Adopted(IDictionary<string, string?>? fetched, TimeSpan remaining) =>
        Of(fetched) is { Count: > 0 } validators ? validators.WithLifetime(remaining) : null;

    public static EntryValidators? OfEntry(ICacheEntry entry) =>
        entry is ILocalEntry { Validators: { } validators } ? validators : Of(entry.Metadata);

    public static TimeSpan? LifetimeOfEntry(ICacheEntry entry) => entry switch
    {
        ILocalEntry local => local.Validators?.Lifetime,
        EntryWithLifetime stored => stored.Lifetime,
        _ => Of(entry.Metadata)?.Lifetime,
    };

    public static ICacheEntry<T> CreateEntry<T>(ICacheEntryFactory factory, T value, DateTimeOffset expiration, EntryValidators? validators)
    {
        if (validators is not { Lifetime: { } lifetime } || factory is CacheEntryFactory)
        {
            return factory.Create(value, expiration, validators);
        }

        var entry = factory.Create(value, expiration, validators.Count == 0 ? null : validators);
        return entry switch
        {
            ILocalEntry { Validators: var held } when ReferenceEquals(held, validators) => entry,

            // A built-in entry from a custom factory keeps the lifetime in a copy of its own, so its local bookkeeping stays visible.
            ILocalEntry => (ICacheEntry<T>)entry.NewEntry(entry.Expiration, Keeping(entry.Metadata, lifetime)),
            _ => new EntryWithLifetime<T>(entry, lifetime),
        };
    }

    public static ICacheEntry PublicEntry(ICacheEntry entry) =>
        entry is EntryWithLifetime stored ? stored.Entry : entry;

    public static ICacheEntry<T> PublicEntry<T>(ICacheEntry<T> entry) =>
        entry is EntryWithLifetime stored ? (ICacheEntry<T>)stored.Entry : entry;

    public static EntryValidators? Of(IDictionary<string, string?>? metadata)
    {
        if (metadata is null || metadata is EntryValidators)
        {
            return (EntryValidators?)metadata;
        }

        metadata.TryGetValue(ETagKey, out var etag);
        metadata.TryGetValue(LastModifiedKey, out var text);
        var lastModified = DateTimeOffset.TryParseExact(text, "O", CultureInfo.InvariantCulture, DateTimeStyles.None, out var parsed)
            ? parsed
            : (DateTimeOffset?)null;
        return From(etag, lastModified);
    }

    public EntryValidators WithLifetime(TimeSpan? lifetime) => new(ETag, LastModified, lifetime);

    public bool ContainsKey(string key)
    {
        ArgumentNullException.ThrowIfNull(key);
        return key switch
        {
            ETagKey => ETag is not null,
            LastModifiedKey => LastModified.HasValue,
            _ => false,
        };
    }

    public bool TryGetValue(string key, out string? value)
    {
        ArgumentNullException.ThrowIfNull(key);
        value = key switch
        {
            ETagKey => ETag,
            LastModifiedKey => LastModified?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            _ => null,
        };
        return value is not null;
    }

    public bool Contains(KeyValuePair<string, string?> item) =>
        TryGetValue(item.Key, out var value) && value == item.Value;

    public void CopyTo(KeyValuePair<string, string?>[] array, int arrayIndex)
    {
        ArgumentNullException.ThrowIfNull(array);
        ArgumentOutOfRangeException.ThrowIfNegative(arrayIndex);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(arrayIndex, array.Length);
        if (array.Length - arrayIndex < Count)
        {
            throw new ArgumentException("The destination array has insufficient space.", nameof(array));
        }

        foreach (var pair in this)
        {
            array[arrayIndex++] = pair;
        }
    }

    public IEnumerator<KeyValuePair<string, string?>> GetEnumerator()
    {
        if (ETag is not null)
        {
            yield return new KeyValuePair<string, string?>(ETagKey, ETag);
        }

        if (TryGetValue(LastModifiedKey, out var lastModified))
        {
            yield return new KeyValuePair<string, string?>(LastModifiedKey, lastModified);
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    public void Add(string key, string? value) => throw new NotSupportedException();

    public void Add(KeyValuePair<string, string?> item) => throw new NotSupportedException();

    public bool Remove(string key) => throw new NotSupportedException();

    public bool Remove(KeyValuePair<string, string?> item) => throw new NotSupportedException();

    public void Clear() => throw new NotSupportedException();

    /// <summary>Validators that hold <paramref name="lifetime"/> and show <paramref name="shown"/>, the metadata the factory gave its entry.</summary>
    internal static EntryValidators Keeping(IDictionary<string, string?>? shown, TimeSpan lifetime) => shown switch
    {
        null => new EntryValidators(null, null, lifetime),
        EntryValidators validators => validators.WithLifetime(lifetime),
        _ => new ValidatorsWithFactoryMetadata(Of(shown), shown, lifetime),
    };

    private sealed class ValidatorsWithFactoryMetadata(EntryValidators? validators, IDictionary<string, string?> shown, TimeSpan lifetime)
        : EntryValidators(validators?.ETag, validators?.LastModified, lifetime)
    {
        public override IDictionary<string, string?>? Shown => shown;
    }

    // A custom factory can return the same entry for several writes with different lifetimes.
    private abstract class EntryWithLifetime(ICacheEntry entry, TimeSpan lifetime)
    {
        public ICacheEntry Entry { get; } = entry;

        public TimeSpan Lifetime { get; } = lifetime;
    }

    private sealed class EntryWithLifetime<T>(ICacheEntry<T> entry, TimeSpan lifetime) : EntryWithLifetime(entry, lifetime), ICacheEntry<T>
    {
        public T? Value => entry.Value;

        object? ICacheEntry.Value => Entry.Value;

        public DateTimeOffset Expiration => entry.Expiration;

        public IDictionary<string, string?>? Metadata => entry.Metadata;

        public bool Found => entry.Found;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null)
        {
            var copy = entry.NewEntry(expiration, metadata);
            return metadata is null && copy is ICacheEntry<T> typed ? new EntryWithLifetime<T>(typed, Lifetime) : copy;
        }
    }

    private sealed class ValueView(EntryValidators owner) : ICollection<string?>
    {
        public int Count => owner.Count;

        public bool IsReadOnly => true;

        public bool Contains(string? item) =>
            (owner.ETag is not null && owner.ETag == item)
            || (owner.TryGetValue(LastModifiedKey, out var lastModified) && lastModified == item);

        public void CopyTo(string?[] array, int arrayIndex)
        {
            ArgumentNullException.ThrowIfNull(array);
            ArgumentOutOfRangeException.ThrowIfNegative(arrayIndex);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(arrayIndex, array.Length);
            if (array.Length - arrayIndex < Count)
            {
                throw new ArgumentException("The destination array has insufficient space.", nameof(array));
            }

            foreach (var value in this)
            {
                array[arrayIndex++] = value;
            }
        }

        public IEnumerator<string?> GetEnumerator()
        {
            foreach (var pair in owner)
            {
                yield return pair.Value;
            }
        }

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public void Add(string? item) => throw new NotSupportedException();

        public bool Remove(string? item) => throw new NotSupportedException();

        public void Clear() => throw new NotSupportedException();
    }
}
