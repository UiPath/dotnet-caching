namespace UiPath.Caching.Migration;

/// <summary>One managed cache as the mover moves it: the same promotion as a read-through, for a key found by scan.</summary>
internal interface IMoveTarget
{
    string CacheId { get; }

    /// <summary>The cache declares <c>NoOrigin</c>, so <c>MoveMinTtl</c> never applies to it.</summary>
    bool NoOrigin { get; }

    /// <summary>False when <see cref="MoveBackAsync"/> refuses every key of the cache.</summary>
    bool MovesBack => false;

    ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken);

    /// <summary>Reads what the mover would find at <paramref name="key"/> and writes nothing: no fence, no publish, no delete, no counter.</summary>
    ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken);

    /// <summary>The target of the same cache for another live version, over that version's keys; null when the cache's keys carry no version.</summary>
    IMoveTarget? ForVersion(string version) => null;

    /// <summary>The reverse move of a key found by a scan of N to L, with no minimum life.</summary>
    ValueTask<MoveResult> MoveBackAsync(string key, string identity, IMoveOwnership ownership, CancellationToken cancellationToken) =>
        ValueTask.FromResult(MoveResult.Skip(MoveResult.NoReverse));
}
