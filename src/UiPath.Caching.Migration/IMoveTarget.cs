namespace UiPath.Caching.Migration;

/// <summary>One managed cache as the mover moves it: the same promotion as a read-through, for a key found by scan.</summary>
internal interface IMoveTarget
{
    string CacheId { get; }

    /// <summary>The cache declares <c>NoOrigin</c>, so <c>MoveMinTtl</c> never applies to it.</summary>
    bool NoOrigin { get; }

    /// <param name="minTtl">The remaining life below which a key is left alone; zero moves every key.</param>
    /// <param name="identity">The state identity the runner holds; a key is refused with <c>identity</c> when the admitted unit runs under another.</param>
    /// <param name="ownership">Asked before every step of the promotion that writes and before every retry; a key is left for the next owner, uncounted, when it says no.</param>
    /// <param name="observeSourceTtl">Receives the source TTL and its request time in Unix milliseconds. Null when no observation is needed.</param>
    ValueTask<MoveResult> MoveAsync(string key, TimeSpan minTtl, string identity, IMoveOwnership ownership, Action<long, long>? observeSourceTtl, CancellationToken cancellationToken);

    /// <summary>Reads what the mover would find at <paramref name="key"/> and writes nothing: no fence, no publish, no delete, no counter.</summary>
    /// <param name="decode">Decode the value to judge it and measure its encoding; false classifies using the stored size, key mapping and remaining life without calling the codec.</param>
    ValueTask<DryRunProbe> ProbeAsync(string key, TimeSpan minTtl, bool decode, CancellationToken cancellationToken);

    /// <summary>The target of the same cache for another live version, over that version's keys; null when the cache's keys carry no version.</summary>
    IMoveTarget? ForVersion(string version) => null;

    /// <summary>The reverse move of a key found by a scan of N to L, with no minimum life.</summary>
    ValueTask<MoveResult> MoveBackAsync(string key, string identity, IMoveOwnership ownership, CancellationToken cancellationToken) =>
        ValueTask.FromResult(MoveResult.Skip("no_reverse"));
}
