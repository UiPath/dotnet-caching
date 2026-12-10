namespace UiPath.Caching.KeyMove;

internal interface IAckedIdentitySource
{
    /// <returns>The acknowledged identity, or null for none, which the advertiser publishes as <c>&lt;g&gt;@0</c>.</returns>
    AckedIdentity? AckedFor(string group);

    /// <returns>True while the node has never known a durable state of the group, which the advertiser publishes as <c>&lt;g&gt;@-</c>.</returns>
    bool KnowsNoState(string group);
}
