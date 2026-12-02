namespace UiPath.Caching.Negotiation;

/// <summary>The configured and current ability to write an entry frame.</summary>
internal interface IEntryFrameWrites
{
    /// <summary>Whether entry frames are a configured write format, independent of the current gate.</summary>
    bool Configured { get; }

    bool Allowed { get; }
}
