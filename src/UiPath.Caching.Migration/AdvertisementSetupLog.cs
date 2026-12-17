namespace UiPath.Caching.Migration;

internal static partial class AdvertisementSetupLog
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "The router runs without a node advertisement: Redis:FormatNegotiation AdvertiseInterval and LivenessWindow must be positive.")]
    public static partial void NoAdvertisementIntervals(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The router could not set up its node advertisement; it runs without one.")]
    public static partial void SetupFailed(ILogger logger, Exception exception);

    [LoggerMessage(Level = LogLevel.Information, Message = "The cutover gate does not look for nodes that read the application's streams without a router: the application registers no Redis Streams transport, or the transport or its broadcast is switched off.")]
    public static partial void NoStreamsTransport(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "The cutover gate does not look for nodes that read the application's streams without a router: the application has neither a Redis Streams MaintainerSearchPattern nor a stream key strategy or a KeyNamespace to derive one from, and no topic of it has a stream key strategy of its own.")]
    public static partial void NoStreamPattern(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cutover:IgnoreStreamReaders is set: the cutover gate does not look for nodes that read the application's streams without a router. It is your word that no such node, such as an older application build, is still running.")]
    public static partial void StreamReadersIgnored(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Cutover:IgnoreStreamReaders is '{Value}', which is not true or false. The cutover gate keeps looking for nodes that read the application's streams without a router.")]
    public static partial void InvalidIgnoreStreamReaders(ILogger logger, string value);
}
