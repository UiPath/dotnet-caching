namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

internal sealed record KeySpec(string Name, string Cid, bool NoOrigin = false, bool Hash = false, bool Unmanaged = false, string? InitialL = null, string? InitialN = null, long Ttl = -1)
{
    public string L => "L:" + Name;

    public string N => "N:" + Name;

    public string FenceForward => "mg:G:" + Name;

    public string FenceReverse => "mg:GL:" + Name;

    public string Staging(string nonce) => "mg:stg:" + Name + ":" + nonce;
}
