namespace UiPath.Caching;

/// <summary>Bytes, stored as they are; empty memory reads as a miss, as it does through <see cref="ICache{T}"/>.</summary>
internal readonly struct BytesValue : IStoredValue<ReadOnlyMemory<byte>, ReadOnlyMemory<byte>>
{
    public static ReadOnlyMemory<byte> ToStored(ReadOnlyMemory<byte> value) => value;

    public static Task<ReadOnlyMemory<byte>> ToStored(Task<ReadOnlyMemory<byte>> task) => task;

    public static Task<GeneratedValue<ReadOnlyMemory<byte>>> ToStored(Task<GeneratedValue<ReadOnlyMemory<byte>>> task) => task;

    public static IEqualityComparer<ReadOnlyMemory<byte>> ToStored(IEqualityComparer<ReadOnlyMemory<byte>> comparer, IEqualityComparer<ReadOnlyMemory<byte>>? last) =>
        last is PresentComparer present && present.Wraps(comparer) ? present : new PresentComparer(comparer);

    public static Task<GeneratorResult<ReadOnlyMemory<byte>>> ToStored(Task<GeneratorResult<ReadOnlyMemory<byte>>> task) => task;

    public static CacheValue<ReadOnlyMemory<byte>> FromStored(ReadOnlyMemory<byte> stored) => stored.IsEmpty ? default : new(true, stored);

    public static ValueTask<ReadOnlyMemory<byte>> FromStored(ValueTask<ReadOnlyMemory<byte>> task) => task;

    public static ValueTask<FillResult<ReadOnlyMemory<byte>>> FromStored(ValueTask<FillResult<ReadOnlyMemory<byte>>> task) => task;

    public static ValueTask<ChangeResult<ReadOnlyMemory<byte>>> FromStored(ValueTask<ChangeResult<ReadOnlyMemory<byte>>> task) => task;

    public static GeneratorContext<ReadOnlyMemory<byte>> FromStored(GeneratorContext<ReadOnlyMemory<byte>> context) => context.PreviousValue.IsEmpty ? default : context;

    private sealed class PresentComparer(IEqualityComparer<ReadOnlyMemory<byte>> comparer) : IEqualityComparer<ReadOnlyMemory<byte>>
    {
        public bool Wraps(IEqualityComparer<ReadOnlyMemory<byte>> other) => ReferenceEquals(comparer, other);

        public bool Equals(ReadOnlyMemory<byte> x, ReadOnlyMemory<byte> y) => x.IsEmpty || y.IsEmpty ? x.IsEmpty && y.IsEmpty : comparer.Equals(x, y);

        public int GetHashCode(ReadOnlyMemory<byte> obj) => obj.IsEmpty ? 0 : comparer.GetHashCode(obj);
    }
}
