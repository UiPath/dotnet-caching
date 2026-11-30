namespace UiPath.Caching.Negotiation;

/// <summary>Whether this node can write an entry frame now.</summary>
internal interface IEntryFrameWrites
{
    bool Allowed { get; }
}
