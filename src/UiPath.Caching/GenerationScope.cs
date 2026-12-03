namespace UiPath.Caching;

/// <summary>What a generation runs under: its token, the shared run when it has one, so it can tell that every caller has left and not store over a newer value, the run's end when this frame is the one that ends it, and the token of the key's fill watch.</summary>
internal readonly record struct GenerationScope(IInFlightRun? Run, CancellationToken Token, IInFlightEnd<object?>? End = null, long Fill = BackgroundWrites.Untracked)
{
    public bool IsAbandoned => Run?.IsAbandoned == true;

    /// <summary>The inner tier could not confirm the miss this generation answers, so its value is kept locally only, as while the tier is disconnected.</summary>
    public bool InnerUnconfirmed => Fill == BackgroundWrites.UnconfirmedRead;

    /// <summary>The scope for a frame inside the one that ends the run, so the inner one does not end it first.</summary>
    public GenerationScope Inner => this with { End = null };

    /// <summary>The scope of a generation after a miss the inner tier could not confirm; it rides in the fill token, which such a generation never takes, so no frame grows.</summary>
    public GenerationScope AfterUnconfirmedRead() => this with { Fill = BackgroundWrites.UnconfirmedRead };

    /// <summary>Ends the run with <paramref name="result"/>, when this frame ends it: out of the table before the caller that started it sees the result.</summary>
    public void Complete(object? result) => End?.Complete(result);

    /// <summary>Ends the run with <paramref name="failure"/>, when this frame ends it.</summary>
    public void Fail(Exception failure) => End?.Fail(failure);
}
