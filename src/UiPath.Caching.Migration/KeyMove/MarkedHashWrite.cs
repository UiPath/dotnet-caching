namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The reply of HSETC setm: the code, the usual HSETC result of a committed write, and the record's field count and the exact marker value that was written.</summary>
internal readonly record struct MarkedHashWrite(long Code, long Result, long Length = 0, string? Marker = null)
{
    public bool Committed => Code >= 0;
}
