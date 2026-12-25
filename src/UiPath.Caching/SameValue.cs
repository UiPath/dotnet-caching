namespace UiPath.Caching;

/// <summary>A class or a nullable struct, stored as it is.</summary>
internal readonly struct SameValue<TValue> : IStoredValue<TValue, TValue>
{
    public static TValue ToStored(TValue value) => value;

    public static Task<TValue?> ToStored(Task<TValue?> task) => task;

    public static Task<GeneratedValue<TValue>> ToStored(Task<GeneratedValue<TValue>> task) => task;

    public static IEqualityComparer<TValue> ToStored(IEqualityComparer<TValue> comparer, IEqualityComparer<TValue>? last) => comparer;

    public static Task<GeneratorResult<TValue>> ToStored(Task<GeneratorResult<TValue>> task) => task;

    public static CacheValue<TValue> FromStored(TValue? stored) => stored is null ? default : new(true, stored);

    public static ValueTask<TValue?> FromStored(ValueTask<TValue?> task) => task;

    public static ValueTask<FillResult<TValue>> FromStored(ValueTask<FillResult<TValue>> task) => task;

    public static ValueTask<ChangeResult<TValue>> FromStored(ValueTask<ChangeResult<TValue>> task) => task;

    public static GeneratorContext<TValue> FromStored(GeneratorContext<TValue> context) => context;
}
