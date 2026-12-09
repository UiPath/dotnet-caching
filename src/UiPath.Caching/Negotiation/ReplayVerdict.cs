namespace UiPath.Caching.Negotiation;

/// <summary>What the last node list view says about replaying a write: nodes that all leave a stamped tombstone on a removal let it run, a node that does not ends it, anything unsure holds it.</summary>
internal enum ReplayVerdict
{
    Hold,
    Open,
    Drop,
}
