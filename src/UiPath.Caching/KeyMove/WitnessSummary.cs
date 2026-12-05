using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Both sets of one copy as sizes and digests, enough to prove that the copy covers a peer whose evidence equals its own.</summary>
internal readonly record struct WitnessSummary(long Tokens, WitnessDigest TokenDigest, long Peers, WitnessDigest PeerDigest)
{
    public bool Proves(WitnessSummary peer) =>
        peer.Peers == 0 ||
        TokenDigest.Known && peer.PeerDigest.Known && Tokens == peer.Peers &&
        TokenDigest.Count == Tokens && peer.PeerDigest.Count == peer.Peers && TokenDigest.Sum == peer.PeerDigest.Sum;
}
