namespace UiPath.Caching;

/// <summary><see cref="ICache{TKey, TValue}"/> over an <see cref="ICache{T}"/> of the stored type.</summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The stored type and its converter are type parameters, so the conversion is bound at compile time with no dispatch on a call.")]
internal sealed class TypedKeyCache<TKey, TValue, TStored, TConvert>(ICache<TStored> inner, IPositionalRead<TStored> reader, CacheDefinition<TKey, TValue> definition) : ICache<TKey, TValue>
    where TConvert : IStoredValue<TValue, TStored>
{
    private IEqualityComparer<TStored>? _comparer;

    /// <summary>The name of the provider behind the cache.</summary>
    public string Name => inner.Name;

    public static ICache<TKey, TValue> Open(ICacheFactory factory, CacheDefinition<TKey, TValue> definition)
    {
        var inner = factory.CreateCache<TStored>(definition.Provider, definition.KeyStrategy, definition.Policy);
        return new TypedKeyCache<TKey, TValue, TStored, TConvert>(inner, (IPositionalRead<TStored>)inner, definition);
    }

    public ValueTask<CacheValue<TValue>> TryGetAsync(TKey key, CancellationToken token = default)
    {
        var read = inner.GetAsync(definition.Format(key), token);
        if (read.IsCompletedSuccessfully)
        {
            return new(TConvert.FromStored(read.Result));
        }

        return AnswerAsync(read);
    }

    public ValueTask<CacheValue<TValue>[]> TryGetAsync(TKey[] keys, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Length == 0)
        {
            return new([]);
        }

        var read = reader.GetByPositionAsync(Format(keys), token);
        if (read.IsCompletedSuccessfully)
        {
            return new(Answers(read.Result));
        }

        return AnswerAsync(read);
    }

    public ValueTask<bool> ContainsAsync(TKey key, CancellationToken token = default) =>
        inner.ContainsAsync(definition.Format(key), token);

    public ValueTask<TimeSpan?> TimeToLiveAsync(TKey key, CancellationToken token = default) =>
        inner.TimeToLiveAsync(definition.Format(key), token);

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(TKey key, CancellationToken token = default) =>
        inner.ExpireTimeAsync(definition.Format(key), token);

    public ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return TConvert.FromStored(inner.GetOrAddAsync(definition.Format(key), (key, generator), static (s, t) => TConvert.ToStored(s.generator(s.key, t)), token));
    }

    public ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, TimeSpan expiration, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return TConvert.FromStored(inner.GetOrAddAsync(definition.Format(key), (key, generator), static (s, t) => TConvert.ToStored(s.generator(s.key, t)), expiration, token));
    }

    public ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, DateTimeOffset expiration, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return TConvert.FromStored(inner.GetOrAddAsync(definition.Format(key), (key, generator), static (s, t) => TConvert.ToStored(s.generator(s.key, t)), expiration, token));
    }

    public ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, CancellationToken token = default)
    {
        var (entries, batch) = Batch(keys, generator);
        return entries.Length == 0 ? new([]) : AnswerAsync(inner.GetOrAddAsync(entries, batch, LoadAsync, token), entries.Length);
    }

    public ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, TimeSpan expiration, CancellationToken token = default)
    {
        var (entries, batch) = Batch(keys, generator);
        return entries.Length == 0 ? new([]) : AnswerAsync(inner.GetOrAddAsync(entries, batch, LoadAsync, expiration, token), entries.Length);
    }

    public ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, DateTimeOffset expiration, CancellationToken token = default)
    {
        var (entries, batch) = Batch(keys, generator);
        return entries.Length == 0 ? new([]) : AnswerAsync(inner.GetOrAddAsync(entries, batch, LoadAsync, expiration, token), entries.Length);
    }

    public ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, GeneratorContext<TValue>, CancellationToken, Task<GeneratorResult<TValue>>> generator, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return TConvert.FromStored(inner.GetOrAddAsync(definition.Format(key), (key, generator), static (s, context, t) => TConvert.ToStored(s.generator(s.key, TConvert.FromStored(context), t)), token));
    }

    public ValueTask<TValue?> GetOrAddWithExpirationAsync(TKey key, Func<TKey, CancellationToken, Task<GeneratedValue<TValue>>> generator, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(generator);
        return TConvert.FromStored(inner.GetOrAddWithExpirationAsync(definition.Format(key), (key, generator), static (s, t) => TConvert.ToStored(s.generator(s.key, t)), token));
    }

    public ValueTask<bool> SetAsync(TKey key, TValue value, CancellationToken token = default) =>
        inner.SetAsync(definition.Format(key), TConvert.ToStored(value), token);

    public ValueTask<bool> SetAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default) =>
        inner.SetAsync(definition.Format(key), TConvert.ToStored(value), expiration, token);

    public ValueTask<bool> SetAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default) =>
        inner.SetAsync(definition.Format(key), TConvert.ToStored(value), expiration, token);

    public ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, CancellationToken token = default) =>
        inner.SetAsync(Stored(values), token);

    public ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, TimeSpan expiration, CancellationToken token = default) =>
        inner.SetAsync(Stored(values), expiration, token);

    public ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, DateTimeOffset expiration, CancellationToken token = default) =>
        inner.SetAsync(Stored(values), expiration, token);

    public ValueTask<bool> TryAddAsync(TKey key, TValue value, CancellationToken token = default) =>
        inner.TryAddAsync(definition.Format(key), TConvert.ToStored(value), token);

    public ValueTask<bool> TryAddAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default) =>
        inner.TryAddAsync(definition.Format(key), TConvert.ToStored(value), expiration, token);

    public ValueTask<bool> TryAddAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default) =>
        inner.TryAddAsync(definition.Format(key), TConvert.ToStored(value), expiration, token);

    public ValueTask<bool> RefreshAsync(TKey key, CancellationToken token = default) =>
        inner.RefreshAsync(definition.Format(key), token);

    public ValueTask<bool> RefreshAsync(TKey key, TimeSpan expiration, CancellationToken token = default) =>
        inner.RefreshAsync(definition.Format(key), expiration, token);

    public ValueTask<bool> RefreshAsync(TKey key, DateTimeOffset expiration, CancellationToken token = default) =>
        inner.RefreshAsync(definition.Format(key), expiration, token);

    public ValueTask<bool> RemoveAsync(TKey key, CancellationToken token = default) =>
        inner.RemoveAsync(definition.Format(key), token);

    public ValueTask<bool> RemoveAsync(TKey[] keys, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(keys);
        return keys.Length == 0 ? new(true) : inner.RemoveAsync(Format(keys), token);
    }

    public ValueTask ClearAsync(CancellationToken token = default) => inner.ClearAsync(token);

    public ValueTask<FillResult<TValue>> TryFillAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default) =>
        TConvert.FromStored(inner.TryFillAsync(definition.Format(key), TConvert.ToStored(value), expiration, token));

    public ValueTask<FillResult<TValue>> TryFillAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default) =>
        TConvert.FromStored(inner.TryFillAsync(definition.Format(key), TConvert.ToStored(value), expiration, token));

    public ValueTask<ChangeResult<TValue>> SetIfChangedAsync(TKey key, TValue value, IEqualityComparer<TValue> comparer, TimeSpan expiration, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(comparer);
        return TConvert.FromStored(inner.SetIfChangedAsync(definition.Format(key), TConvert.ToStored(value), Stored(comparer), expiration, token));
    }

    public ValueTask<ChangeResult<TValue>> SetIfChangedAsync(TKey key, TValue value, IEqualityComparer<TValue> comparer, DateTimeOffset expiration, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(comparer);
        return TConvert.FromStored(inner.SetIfChangedAsync(definition.Format(key), TConvert.ToStored(value), Stored(comparer), expiration, token));
    }

    private static async ValueTask<CacheValue<TValue>> AnswerAsync(ValueTask<TStored?> read) =>
        TConvert.FromStored(await read.ConfigureAwait(false));

    private static async ValueTask<CacheValue<TValue>[]> AnswerAsync(ValueTask<TStored?[]> read) =>
        Answers(await read.ConfigureAwait(false));

    private static ValueTask<CacheValue<TValue>[]> AnswerAsync(ValueTask<KeyValuePair<int, TStored?>[]> read, int count)
    {
        if (read.IsCompletedSuccessfully)
        {
            return new(Answers(read.Result, count));
        }

        return Awaited(read, count);

        static async ValueTask<CacheValue<TValue>[]> Awaited(ValueTask<KeyValuePair<int, TStored?>[]> pending, int count) =>
            Answers(await pending.ConfigureAwait(false), count);
    }

    private static CacheValue<TValue>[] Answers(TStored?[] stored)
    {
        var values = new CacheValue<TValue>[stored.Length];
        for (var i = 0; i < stored.Length; i++)
        {
            values[i] = TConvert.FromStored(stored[i]);
        }

        return values;
    }

    /// <summary>The answer by the position each entry carries as its state.</summary>
    private static CacheValue<TValue>[] Answers(KeyValuePair<int, TStored?>[] stored, int count)
    {
        var values = new CacheValue<TValue>[count];
        foreach (var pair in stored)
        {
            values[pair.Key] = TConvert.FromStored(pair.Value);
        }

        return values;
    }

    private static async Task<KeyValuePair<int, TStored?>[]> LoadAsync(BatchState batch, int[] missing, CancellationToken token)
    {
        var asked = new TKey[missing.Length];
        var positions = new Dictionary<CacheKey, int>(missing.Length);
        for (var i = 0; i < missing.Length; i++)
        {
            asked[i] = batch.Keys[missing[i]];
            positions[batch.Entries[missing[i]].Key] = missing[i];
        }

        var produced = await batch.Generator(asked, token).ConfigureAwait(false) ?? [];
        var loaded = new List<KeyValuePair<int, TStored?>>(produced.Length);
        foreach (var pair in produced)
        {
            if (positions.TryGetValue(batch.Definition.Format(pair.Key), out var position))
            {
                loaded.Add(new(position, TConvert.ToStored(pair.Value!)));
            }
        }

        return [.. loaded];
    }

    private (KeyValuePair<CacheKey, int>[] Entries, BatchState State) Batch(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator)
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(generator);
        var entries = new KeyValuePair<CacheKey, int>[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            entries[i] = new(definition.Format(keys[i]), i);
        }

        return (entries, new(definition, keys, entries, generator));
    }

    private CacheKey[] Format(TKey[] keys)
    {
        var formatted = new CacheKey[keys.Length];
        for (var i = 0; i < keys.Length; i++)
        {
            formatted[i] = definition.Format(keys[i]);
        }

        return formatted;
    }

    private KeyValuePair<CacheKey, TStored?>[] Stored(KeyValuePair<TKey, TValue>[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        var stored = new KeyValuePair<CacheKey, TStored?>[values.Length];
        for (var i = 0; i < values.Length; i++)
        {
            stored[i] = new(definition.Format(values[i].Key), TConvert.ToStored(values[i].Value));
        }

        return stored;
    }

    // Callers pass the same comparer on every call; two at once may each build a wrapper, and either is right.
    private IEqualityComparer<TStored> Stored(IEqualityComparer<TValue> comparer)
    {
        var last = _comparer;
        var stored = TConvert.ToStored(comparer, last);
        if (!ReferenceEquals(stored, last))
        {
            _comparer = stored;
        }

        return stored;
    }

    private readonly record struct BatchState(
        CacheDefinition<TKey, TValue> Definition,
        TKey[] Keys,
        KeyValuePair<CacheKey, int>[] Entries,
        Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> Generator);
}
