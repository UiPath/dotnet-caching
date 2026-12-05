using System.Globalization;
using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>A primary's used bytes and effective Redis limit. Only CONFIG can confirm an unlimited limit.</summary>
internal sealed record PrimaryMemory(EndPoint Endpoint, long? UsedBytes, long? MaxBytes)
{
    public static PrimaryMemory FromInfo(EndPoint endpoint, string? info, long? maxBytesFromConfig)
    {
        var infoMax = Bytes(info, "maxmemory:");
        var limit = maxBytesFromConfig ?? (infoMax is > 0 ? infoMax : null);
        return new PrimaryMemory(endpoint, Bytes(info, "used_memory:"), limit);
    }

    internal static long? DatasetBytesFromInfo(string? info)
    {
        var used = Bytes(info, "used_memory:");
        var startup = Bytes(info, "used_memory_startup:");
        // Startup allocation does not grow with the dataset. Keep the per-key hashtable and other live overhead.
        return startup is not null && used >= startup ? used - startup : used;
    }

    private static long? Bytes(string? info, string field) =>
        long.TryParse(ConnectionProof.InfoField(info, field), NumberStyles.None, CultureInfo.InvariantCulture, out var bytes) ? bytes : null;
}
