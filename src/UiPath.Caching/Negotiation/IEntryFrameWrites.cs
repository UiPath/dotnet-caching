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

    /// <summary>The stamp of a write made now, in Unix milliseconds, or zero while stamps are not written: the gate is closed, or no fresh sample puts this node's clock within the cut of the server's.</summary>
    long WriteStampNow() => 0;

    /// <summary>Starts a write with the frame decision in force when the command is submitted.</summary>
    TResult WithPreciseFrameWrite<TResult>(Func<bool, TResult> submit) => submit(false);
}
