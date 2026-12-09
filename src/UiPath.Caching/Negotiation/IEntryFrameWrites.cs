namespace UiPath.Caching.Negotiation;

/// <summary>The configured and current ability to write an entry frame.</summary>
internal interface IEntryFrameWrites
{
    /// <summary>Whether entry frames are a configured write format, independent of the current gate.</summary>
    bool Configured { get; }

    bool Allowed { get; }

    bool PreciseAllowed => false;

    /// <summary>Whether the node list lets a frame carry a stamp, which a write asks again as it sends: a node that cannot read the stamp may have joined since the frame was built, and a send then drops the stamp. Not about the clock.</summary>
    bool StampAllowed => true;

    /// <summary>The clock that stamps writes and judges a note against the server's; null while the node writes no stamps.</summary>
    WriteStampClock? StampClock => null;

    /// <summary>What the last node list view says about replaying a write, with the number of that view.</summary>
    ReplayView ReplayView => ReplayView.None;

    /// <summary>The stamp of a write made now, in Unix milliseconds, or zero while stamps are not written: the gate is closed, or no fresh sample puts this node's clock within the cut of the server's.</summary>
    long WriteStampNow() => 0;

    /// <summary>The stamp of a write a replay keeps, in Unix milliseconds, or zero: the last clock sample was not within the cut of the server's. The age of the sample and the gate are not asked, since no view or sample is taken while the shared tier is down.</summary>
    long NoteStampNow() => 0;

    /// <summary>Reads the node list once, now: after a restore, which no scheduled read follows at once. Returns when the view is taken or has failed.</summary>
    Task ReadViewAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    /// <summary>Runs <paramref name="handler"/> after each view is taken, until the returned handle is disposed.</summary>
    IDisposable OnView(Action handler) => NoView.Instance;

    /// <summary>Starts a write with the frame decision in force when the command is submitted.</summary>
    TResult WithPreciseFrameWrite<TResult>(Func<bool, TResult> submit) => submit(false);

    private sealed class NoView : IDisposable
    {
        public static readonly NoView Instance = new();

        public void Dispose()
        {
        }
    }
}
