using Microsoft.Extensions.Logging;

namespace UiPath.Caching.Migration;

internal static partial class AdvertisementSetupLog
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "The router runs without a node advertisement: Redis:FormatNegotiation AdvertiseInterval and LivenessWindow must be positive.")]
    public static partial void NoAdvertisementIntervals(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router could not set up its node advertisement; it runs without one.")]
    public static partial void SetupFailed(ILogger logger, Exception exception);
}
