namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceClaims(ClaimValue? Src, ClaimValue? Mirror, bool SrcMalformed, ClaimRecord? MirrorRecord)
{
    public bool MirrorKnown => MirrorRecord is not null;

    public bool MirrorMalformed => MirrorRecord?.Malformed == true;
}
