namespace UiPath.Caching.Migration.KeyMove;

internal static class RedisConnectorDecorators
{
    internal const int MaxDepth = 16;

    /// <summary>The library connector under any wrappers that implement <see cref="IRedisConnectorDecorator"/>, or null when the innermost connector is not a <see cref="RedisConnector"/>.</summary>
    internal static RedisConnector? Library(IRedisConnector connector)
    {
        var current = connector;
        for (var depth = 0; ; depth++)
        {
            if (current is RedisConnector redis)
            {
                return redis;
            }

            if (current is not IRedisConnectorDecorator decorator)
            {
                return null;
            }

            if (depth >= MaxDepth)
            {
                throw new InvalidOperationException($"A connector is wrapped more than {MaxDepth} levels deep; its IRedisConnectorDecorator.Inner chain may loop.");
            }

            current = decorator.Inner ?? throw new InvalidOperationException($"{decorator.GetType().Name}.Inner is null.");
        }
    }
}
