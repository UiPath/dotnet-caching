namespace UiPath.Caching;

[ExcludeFromCodeCoverage]
internal static class LoggerFactoryExtensions
{
    extension(ILoggerFactory? loggerFactory)
    {
        internal ILogger<T> Create<T>() =>
        loggerFactory?.CreateLogger<T>() ?? NullLogger<T>.Instance;
    }
}
