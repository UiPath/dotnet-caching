namespace UiPath.Caching;

/// <summary>What differs between the entries of the plain and the hash multilayer caches; the flow they share is the layered entry flow of <see cref="MultilayerCacheBase"/>.</summary>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "A struct shape keeps the shared flow free of virtual calls; C# has no associated types, so the value, options and write result are type parameters.")]
internal interface ILayeredShape<TValue, TOptions, TWrite>
    where TOptions : struct, ILayeredOptions<TOptions>
{
    /// <summary>The value type the telemetry names.</summary>
    Type EntryType { get; }

    /// <summary>The kind of cache the telemetry and logs name: <c>cache</c> or <c>hash</c>.</summary>
    string Kind { get; }

    /// <summary>Whether the inner tier is the null one, which has nothing to share or keep.</summary>
    bool InnerIsNull { get; }

    /// <summary>Whether the inner cache offers the snapshot read adoption needs; one that does not never adopts.</summary>
    bool CanAdopt { get; }

    /// <summary>Whether a store after a generator can compare against what <see cref="ReadForAdoptionAsync"/> saw.</summary>
    bool CanStamp { get; }

    IStampedTier? StampedTier { get; }

    /// <summary>Whether the value is nothing a caller could use: null for a plain entry, null or no fields for a hash.</summary>
    bool IsEmpty(TValue? value);

    /// <summary>The value to store for one the generator produced: a hash stores no null.</summary>
    TValue Present(TValue? value);

    TOptions BuildOptions(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token);

    /// <summary>The options under a deadline made here from <paramref name="duration"/> and the jitter, as a rehydrate makes its fresh deadline; a shape that anchors its writes takes the anchor there.</summary>
    TOptions BuildJittered(CacheKey cacheKey, TimeSpan duration, TimeSpan? jitter, CancellationToken token);

    /// <summary>The options under an instant the generator named, which the library first validates here; a shape that anchors its writes takes the anchor of that reading.</summary>
    TOptions BuildOwn(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token);

    /// <summary>The rehydrate run under the shape that takes the anchor of its fresh deadline, when the inner tier takes one; null when this shape's own flow runs it.</summary>
    ValueTask? RehydrateAnchored(CacheKey originalCacheKey, DateTimeOffset entryExpiration, Func<CancellationToken, Task<TValue>> generator, CachePolicy policy, TimeSpan duration, TimeSpan? jitter, RehydrateRun run, RehydrateOverride? shaped, CancellationToken ct);

    ValueTask<ICacheEntry<TValue>> ReadInnerAsync(TOptions options, CachePolicy policy);

    /// <summary>The inner read of a caller that can adopt an expired copy: a miss may carry it as an <see cref="IStaleMiss"/>.</summary>
    ValueTask<ICacheEntry<TValue>> ReadInnerOrStaleAsync(TOptions options, CachePolicy policy);

    /// <summary>The read that decides an adoption: an atomic snapshot of value and lifetime, and a failure thrown rather than answered as a miss; what it saw goes in <paramref name="stamp"/> when the shape can compare against it.</summary>
    ValueTask<ICacheEntry<TValue>> ReadForAdoptionAsync(TOptions options, CachePolicy policy, StampBox stamp);

    /// <summary>Stores the value only if the key still holds what the adoption read saw, and keeps it locally when it does; only for a shape that <see cref="CanStamp"/>.</summary>
    ValueTask<StampedWrite> StoreStampedAsync(TOptions options, TValue value, CachePolicy policy, StampBox stamp);

    /// <summary>Takes what the inner tier holds into the options of the local copy: its deadline, and what only this kind of entry has.</summary>
    void Adopt(ref TOptions options, ICacheEntry<TValue> fetched);

    void LogFoundInner(TOptions options);

    /// <summary>Writes the value to the local tier, no longer than <paramref name="maxExpiration"/>; <paramref name="policy"/> says whether a peer's write refreshes it.</summary>
    bool KeepLocal(TOptions options, TValue value, TimeSpan? maxExpiration, CachePolicy policy);

    /// <summary>As <see cref="KeepLocal"/>, for a value read with its bounds: the local item is the library's observed entry, so the bounds stay with the copy.</summary>
    bool KeepObserved(TOptions options, TValue value, ObservedBounds observed, TimeSpan? maxExpiration, CachePolicy policy);

    /// <summary>Writes the value to the inner tier; a write that throws counts as refused, not as failed, only when <paramref name="keepRefused"/>.</summary>
    ValueTask<TWrite> WriteInnerAsync(TOptions options, TValue value, CachePolicy policy, bool keepRefused, BackgroundWrites.Keeper keeper);

    /// <summary>Whether the inner tier took the write.</summary>
    bool Written(TWrite write);

    /// <summary>What the write counted for the event that announces it.</summary>
    VersionedWrite Counted(TWrite write);

    /// <summary>The version the local copy stands on after the write.</summary>
    long Version(TWrite write);

    /// <summary>Keeps the value locally while the inner tier is disconnected.</summary>
    bool KeepWhileDisconnected(TOptions options, TValue value, TimeSpan? maxExpiration, ICacheEntry<TValue>? entry, CachePolicy policy);

    /// <summary>Keeps the value locally after an inner write, as the write's turn allows.</summary>
    bool KeepWritten(BackgroundWrites.Keeper keeper, TOptions options, TValue value, TimeSpan? maxExpiration, ICacheEntry<TValue>? entry, long version, CachePolicy policy);

    /// <summary>Starts the event that announces the write; may throw.</summary>
    ValueTask<bool> AnnounceSetAsync(TOptions options, VersionedWrite counted, EventCause cause);
}
