namespace UiPath.Caching.KeyMove;

/// <summary>Which groups move between two instances, for the step rules that apply only to them.</summary>
internal interface IInstanceMoveGroups
{
    bool InstanceMove(string group);
}
