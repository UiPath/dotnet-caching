namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a start gate judged for one side: the mode stored when it read, and the mode its reading gives.</summary>
internal readonly record struct ReplicaModeChange(ReplicaMode? Stored, ReplicaMode Judged);
