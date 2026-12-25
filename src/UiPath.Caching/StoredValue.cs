namespace UiPath.Caching;

/// <summary>How a typed cache of <typeparamref name="TValue"/> keeps its values in a cache of <typeparamref name="TStored"/>.</summary>
internal interface IStoredValue<TValue, TStored>
{
    static abstract TStored ToStored(TValue value);

    static abstract Task<TStored?> ToStored(Task<TValue?> task);

    static abstract Task<GeneratedValue<TStored>> ToStored(Task<GeneratedValue<TValue>> task);

    /// <summary>The comparer of stored values: <paramref name="last"/> when it already stands for <paramref name="comparer"/>.</summary>
    static abstract IEqualityComparer<TStored> ToStored(IEqualityComparer<TValue> comparer, IEqualityComparer<TStored>? last);

    static abstract Task<GeneratorResult<TStored>> ToStored(Task<GeneratorResult<TValue>> task);

    static abstract CacheValue<TValue> FromStored(TStored? stored);

    static abstract ValueTask<TValue?> FromStored(ValueTask<TStored?> task);

    static abstract ValueTask<FillResult<TValue>> FromStored(ValueTask<FillResult<TStored>> task);

    static abstract ValueTask<ChangeResult<TValue>> FromStored(ValueTask<ChangeResult<TStored>> task);

    static abstract GeneratorContext<TValue> FromStored(GeneratorContext<TStored> context);
}
