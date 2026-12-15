namespace UiPath.Caching.Migration.KeyMove;

internal interface IAckedIdentitySource
{
    AckedIdentity? AckedFor(string group);

    bool KnowsNoState(string group);
}
