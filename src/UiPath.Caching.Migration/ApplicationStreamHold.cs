using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The hold of a move's streams as the application's own maintainer sees it: it holds only while the application's connection is one the move reads or writes, so a maintainer on a server the move never touches still cleans up there.</summary>
internal sealed class ApplicationStreamHold(IStreamGroupHold inner, Func<bool> servesMove) : IStreamGroupHold
{
    internal bool ServesMove => servesMove();

    public bool Holds(string stream, string group) => servesMove() && inner.Holds(stream, group);

    public bool HoldsStream(string stream) => servesMove() && inner.HoldsStream(stream);
}
