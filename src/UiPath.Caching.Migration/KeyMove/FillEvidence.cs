namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a two-copy read that ended in a miss saw. The fill of the generated value is stored only while the side it goes to still holds exactly this.</summary>
internal sealed record FillEvidence(string Id, RecordSide Side)
{
    /// <summary>Both copies were absent, neither was rolled back, and the token set of <see cref="Side"/> can be named to a command. Any other miss only carries its identity.</summary>
    public bool Usable { get; private init; }

    /// <summary>The size of the token set of <see cref="Side"/>.</summary>
    public long Tokens { get; private init; }

    /// <summary>The member digest of the set; null when <see cref="Members"/> names it, or when it is empty.</summary>
    public long? Digest { get; private init; }

    public RedisValue[] Members { get; private init; } = [];

    /// <summary>Every token of the other side is witnessed here, so a failover that brings back its old copy reads as rolled.</summary>
    public bool OtherProven { get; private init; }

    /// <summary>The evidence of two absent copies that cover each other.</summary>
    public static FillEvidence Of(string id, RecordSide side, WitnessSample own, WitnessSample other)
    {
        if (own.Summary is not { } mine || other.Summary is not { } theirs)
        {
            var members = own.Key.Tokens;
            return new FillEvidence(id, side) { Usable = true, Tokens = members.Length, Members = members, OtherProven = other.Key.Tokens.Length == own.Key.PeerWitnesses.Length };
        }

        long? digest = mine.TokenDigest is { Known: true } known && known.Count == mine.Tokens ? known.Sum : null;
        return new FillEvidence(id, side) { Usable = mine.Tokens == 0 || digest is not null, Tokens = mine.Tokens, Digest = mine.Tokens == 0 ? null : digest, OtherProven = theirs.Tokens == mine.Peers };
    }
}
