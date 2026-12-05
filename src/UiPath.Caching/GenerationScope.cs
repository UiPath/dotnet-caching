namespace UiPath.Caching;

/// <summary>What a generation runs under: its token, the shared run when it has one, so it can tell that every caller has left and not store over a newer value, the run's end when this frame is the one that ends it, and the token of the key's fill watch.</summary>
internal readonly record struct GenerationScope(IInFlightRun? Run, CancellationToken Token, IInFlightEnd<object?>? End = null, long Fill = BackgroundWrites.Untracked)
{
    public bool IsAbandoned => Run?.IsAbandoned == true;

    /// <summary>The inner tier could not confirm the miss this generation answers, so its value is kept locally only, as while the tier is disconnected.</summary>
    public bool InnerUnconfirmed => FillTokens.IsUnconfirmed(Fill);

    /// <summary>The scope for a frame inside the one that ends the run, so the inner one does not end it first.</summary>
    public GenerationScope Inner => this with { End = null };

    /// <summary>The scope for a new watch of the same generation: no token, and the mark kept.</summary>
    public GenerationScope Unwatched => this with { Fill = InnerUnconfirmed ? FillTokens.MarkUnconfirmed(BackgroundWrites.Untracked) : BackgroundWrites.Untracked };

    /// <summary>The scope of a generation after a miss the inner tier could not confirm; the mark rides in the fill token, with the watch the generation still takes, so no frame grows.</summary>
    public GenerationScope AfterUnconfirmedRead() => this with { Fill = FillTokens.MarkUnconfirmed(Fill) };

    /// <summary>The scope of a generation after the caller's read of the inner tier: marked when the tier could not confirm the miss.</summary>
    public GenerationScope After(InnerRead read) => read == InnerRead.Unconfirmed ? AfterUnconfirmedRead() : this;

    /// <summary>The scope after a read of the inner tier: marked when it could not confirm the miss, unmarked when it did. Only before a watch is taken.</summary>
    public GenerationScope AfterRead(ICacheEntry? read) => this with { Fill = read is IUnconfirmedMiss ? FillTokens.MarkUnconfirmed(BackgroundWrites.Untracked) : BackgroundWrites.Untracked };

    /// <summary>Ends the run with <paramref name="result"/>, when this frame ends it: out of the table before the caller that started it sees the result.</summary>
    public void Complete(object? result) => End?.Complete(result);

    /// <summary>Ends the run with <paramref name="failure"/>, when this frame ends it.</summary>
    public void Fail(Exception failure) => End?.Fail(failure);
}
