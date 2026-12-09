namespace UiPath.Caching.KeyMove;

/// <summary>Live settings of an instance move, read on each leader pass; a stage source may implement it, and its absence means the defaults.</summary>
internal interface IInstanceMoveSettingsSource
{
    InstanceMovePauseSettings PauseSettings(string group);
}
