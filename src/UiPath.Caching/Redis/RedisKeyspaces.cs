namespace UiPath.Caching.Redis;

public static class RedisKeyspaces
{
    public const string String = "s";
    
    public const string Hash  = "h";
    
    public const string PubSub = "ps";
    
    public const string Streams  = "st";

    /// <summary>The planned-maintenance probe key.</summary>
    public const string Maintenance = "pm";
}
