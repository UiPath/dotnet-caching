using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Makes the publish of a promotion reach the server after the life its capture saw, with no wait: the time of the capture that the publish carries is moved back.</summary>
internal sealed class LatePublish(TimeSpan by)
{
    private bool _next;

    /// <summary>The next script is the publish.</summary>
    public void Arm() => _next = true;

    public IDatabase Over(IDatabase database) => InterceptingProxy.Wrap(database, (method, args) =>
    {
        if (_next && method.Name == nameof(IDatabase.ScriptEvaluateAsync))
        {
            _next = false;

            // The publish scripts of a string and of a hash both take the time of the capture last.
            var values = (RedisValue[])args[2]!;
            values[^1] = (long)values[^1] - (long)by.TotalMilliseconds;
        }

        return InterceptingProxy.Proceed;
    });
}
