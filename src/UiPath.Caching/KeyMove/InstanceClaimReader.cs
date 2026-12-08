using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class InstanceClaimReader(ClaimStore src, ClaimStore dstMirror)
{
    private const string AuthorityKind = "im:";
    private const string MirrorKind = "imd:";

    /// <param name="mirrorFirst">Reads the mirror before the Src, so a Src that still shows a claim proves no later move had settled on the mirror when it was read; a mirror repair from the read needs this order.</param>
    public async Task<InstanceClaims> ReadAsync(string group, CancellationToken cancellationToken, bool mirrorFirst = false)
    {
        var mirrorRead = mirrorFirst ? await TryReadMirrorAsync(cancellationToken).ConfigureAwait(false) : null;
        var authority = await src.ReadAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        var mirror = mirrorFirst ? mirrorRead : await TryReadMirrorAsync(cancellationToken).ConfigureAwait(false);
        return new InstanceClaims(authority.Moves.GetValueOrDefault(AuthorityKind + group), mirror?.Moves.GetValueOrDefault(MirrorKind + group), authority.Malformed, mirror);
    }

    public async Task<ClaimFields?> FieldsAsync(string group, CancellationToken cancellationToken)
    {
        var claims = await ReadAsync(group, cancellationToken).ConfigureAwait(false);
        if (claims.SrcMalformed)
        {
            return null;
        }

        if (claims.Src is { } authority)
        {
            var release = authority.Cert.Length > 0 ? $"{authority.Token}:{authority.Cert}" : null;
            if (authority.IsLive)
            {
                return new ClaimFields(authority.Descriptor, authority.Token, release);
            }

            return release is null ? null : new ClaimFields(null, null, release);
        }

        return claims.Mirror is { IsLive: true } mirror && !claims.MirrorMalformed ? new ClaimFields(mirror.Descriptor, mirror.Token, null) : null;
    }

    private async Task<ClaimRecord?> TryReadMirrorAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await dstMirror.ReadAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }
}
