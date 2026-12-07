namespace UiPath.Caching;

/// <summary>Refuses a <see cref="GeneratedValue{T}.Storage"/> the enum does not define, where a cache reads it.</summary>
internal static class GeneratedStorageCheck
{
    internal const string UndefinedStorage = "GeneratedValue<T>.Storage is not a defined GeneratedStorage value.";

    /// <summary>The storage, when <see cref="GeneratedStorage"/> defines it; throws <see cref="ArgumentOutOfRangeException"/> otherwise.</summary>
    internal static GeneratedStorage Defined(GeneratedStorage storage) =>
        storage is GeneratedStorage.Both or GeneratedStorage.MemoryOnly or GeneratedStorage.None
            ? storage
            : throw new UndefinedStorageException(storage);

    /// <summary>The refusal of an undefined storage, which a failure fallback must not take for a failed generator.</summary>
    internal sealed class UndefinedStorageException(GeneratedStorage storage)
        : ArgumentOutOfRangeException(nameof(storage), storage, UndefinedStorage);
}
