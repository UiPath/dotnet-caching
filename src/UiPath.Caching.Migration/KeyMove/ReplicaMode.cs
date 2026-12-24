namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Whether the replicas of one side's server confirm a write.</summary>
internal enum ReplicaMode
{
    Confirmed,
    Unconfirmed,
}
