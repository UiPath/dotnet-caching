namespace UiPath.Caching;

/// <summary>A plain struct, stored as its nullable form so that a miss is not the default value.</summary>
internal readonly struct NullableValue<TValue> : IStoredValue<TValue, TValue?>
    where TValue : struct
{
    public static TValue? ToStored(TValue value) => value;

    public static async Task<TValue?> ToStored(Task<TValue> task) => await task.ConfigureAwait(false);

    public static async Task<GeneratedValue<TValue?>> ToStored(Task<GeneratedValue<TValue>> task)
    {
        var generated = await task.ConfigureAwait(false);
        return new(generated.Value, generated.Expiration) { SkipFailSafe = generated.SkipFailSafe, Storage = generated.Storage };
    }

    public static IEqualityComparer<TValue?> ToStored(IEqualityComparer<TValue> comparer, IEqualityComparer<TValue?>? last) =>
        last is PresentComparer present && present.Wraps(comparer) ? present : new PresentComparer(comparer);

    public static async Task<GeneratorResult<TValue?>> ToStored(Task<GeneratorResult<TValue>> task)
    {
        var result = await task.ConfigureAwait(false);
        return new(result.Value, result.ETag, result.LastModified, result.Expiration, result.Confirmed) { SkipFailSafe = result.SkipFailSafe };
    }

    public static CacheValue<TValue> FromStored(TValue? stored) => stored is { } value ? new(true, value) : default;

    public static ValueTask<TValue> FromStored(ValueTask<TValue?> task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return new(task.Result.GetValueOrDefault());
        }

        return Awaited(task);

        static async ValueTask<TValue> Awaited(ValueTask<TValue?> pending) => (await pending.ConfigureAwait(false)).GetValueOrDefault();
    }

    public static ValueTask<FillResult<TValue>> FromStored(ValueTask<FillResult<TValue?>> task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return new(Answer(task.Result));
        }

        return Awaited(task);

        static async ValueTask<FillResult<TValue>> Awaited(ValueTask<FillResult<TValue?>> pending) => Answer(await pending.ConfigureAwait(false));
    }

    public static ValueTask<ChangeResult<TValue>> FromStored(ValueTask<ChangeResult<TValue?>> task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return new(Answer(task.Result));
        }

        return Awaited(task);

        static async ValueTask<ChangeResult<TValue>> Awaited(ValueTask<ChangeResult<TValue?>> pending) => Answer(await pending.ConfigureAwait(false));
    }

    public static GeneratorContext<TValue> FromStored(GeneratorContext<TValue?> context) =>
        context.PreviousValue is { } value ? new(value, context.ETag, context.LastModified, context.Identity!) : default;

    private static FillResult<TValue> Answer(FillResult<TValue?> result) => new(result.Outcome, result.Existing.GetValueOrDefault(), result.Expiration);

    private static ChangeResult<TValue> Answer(ChangeResult<TValue?> result) => new(result.Outcome, result.Current.GetValueOrDefault(), result.Expiration);

    private sealed class PresentComparer(IEqualityComparer<TValue> comparer) : IEqualityComparer<TValue?>
    {
        public bool Wraps(IEqualityComparer<TValue> other) => ReferenceEquals(comparer, other);

        public bool Equals(TValue? x, TValue? y) => x is { } first && y is { } second && comparer.Equals(first, second);

        public int GetHashCode(TValue? obj) => comparer.GetHashCode(obj.GetValueOrDefault());
    }
}
