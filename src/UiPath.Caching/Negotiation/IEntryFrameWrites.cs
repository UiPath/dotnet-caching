namespace UiPath.Caching.Negotiation;

/// <summary>The configured and current ability to write an entry frame.</summary>
internal interface IEntryFrameWrites
{
    /// <summary>Whether entry frames are a configured write format, independent of the current gate.</summary>
    bool Configured { get; }

    bool Allowed { get; }

    bool PreciseAllowed => false;

    /// <summary>Starts a write with the frame decision in force when the command is submitted.</summary>
    TResult WithPreciseFrameWrite<TResult>(Func<bool, TResult> submit) => submit(false);
}
