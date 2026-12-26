namespace UiPath.Caching;

/// <summary>The local-tier bookkeeping of a cache entry: read mark, refresh links and local deadline.</summary>
internal interface ILocalEntry
{
    const int NeverRead = 0;

    const long NoRefresh = 0;

    /// <summary>The second of the last read on the cache's monotonic clock, at least 1; <see cref="NeverRead"/> when none has read it.</summary>
    int LastRead { get; }

    /// <summary>False when nothing consults the read mark, so a hit does not stamp it.</summary>
    bool IsTracked { get; }

    /// <summary>The number of the entry a refresh kept, or a merge or a rebuild made, in place of this one; <see cref="NoRefresh"/> until one has. Entries link by number, not by reference, so neither keeps the other alive.</summary>
    long ReplacedBy { get; set; }

    /// <summary>The number shared with the entry this one was kept in place of, or made over; <see cref="NoRefresh"/> when a whole local write or a read stored it.</summary>
    long Replaces { get; set; }

    /// <summary>The deadline of the last write in a local-only tier; <see cref="DateTimeOffset.MinValue"/> when none.</summary>
    DateTimeOffset LocalDeadline { get; set; }

    /// <summary>Validators and lifetime, including entries without public metadata.</summary>
    EntryValidators? Validators { get; }

    /// <summary>The entry's change token fired: a peer's removal, invalidation or write reached the key while the entry was, or was being, stored.</summary>
    bool TokenChanged { get; }

    /// <summary>The bounds of a value that came out of a frame with a window; default for every entry but the library's observed one.</summary>
    ObservedBounds Observed => default;

    /// <summary>Gives <see cref="ReplacedBy"/> the next of <paramref name="numbers"/>, unless it has a number.</summary>
    void NumberReplacement(ref long numbers);

    /// <summary>Marks the entry's change token as fired; set from the token's own change callback, which runs at once on a token that fired before it registered.</summary>
    void MarkTokenChanged();

    /// <summary>Sets whether the entry takes read marks; set before the entry is published.</summary>
    void Track(bool tracked);

    /// <summary>Records a read unless the entry is untracked; writes only when the second changed, so hits on a hot entry share its cache line.</summary>
    void MarkRead(int nowSeconds);
}
