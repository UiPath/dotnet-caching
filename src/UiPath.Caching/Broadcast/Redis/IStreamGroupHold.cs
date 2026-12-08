namespace UiPath.Caching.Broadcast.Redis;

/// <summary>Tells the stream maintainer which streams and consumer groups it must leave alone.</summary>
internal interface IStreamGroupHold
{
    bool Holds(string stream, string group);

    bool HoldsStream(string stream);
}
