namespace UiPath.Caching;

public static class CacheValueFormats
{
    public const int FirstConsumer = 0x10;
    public const int LastConsumer = 0x1E;
    public const int FirstExtended = 0x100;
    public const int LastExtended = 0x1FF;
    public const string JsonName = "json";

    /// <summary>The format id of the headered JSON that <c>AddJsonValueSerializer</c> registers.</summary>
    public const int Json = 0x01;

    /// <summary>What an inventory counts a value under when its format id is no registered one.</summary>
    public const string UnknownName = "unknown";
}
