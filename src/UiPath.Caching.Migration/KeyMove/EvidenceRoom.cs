namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What an effect of a write does beside its own token: it takes the proven tokens once they are due, and checks that the peer witnesses, when given, have room for one more.</summary>
internal readonly record struct EvidenceRoom(RedisKey Proven, RedisKey? PeerWitnesses);
