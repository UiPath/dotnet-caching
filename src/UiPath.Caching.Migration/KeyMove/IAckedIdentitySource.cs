namespace UiPath.Caching.KeyMove;

internal interface IAckedIdentitySource
{
    AckedIdentity? AckedFor(string group);

    bool KnowsNoState(string group);
}
