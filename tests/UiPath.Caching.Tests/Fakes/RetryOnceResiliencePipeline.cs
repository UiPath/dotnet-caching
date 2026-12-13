using StackExchange.Redis;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Replays the callback once after it throws, running <paramref name="beforeRetry"/> first, to move a fake clock for example.</summary>
internal sealed class RetryOnceResiliencePipeline(Action? beforeRetry = null) : IResiliencePipeline
{
    public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
    {
        try
        {
            return await callback(cancellationToken).ConfigureAwait(false);
        }
        catch (RedisException)
        {
            beforeRetry?.Invoke();
            return await callback(cancellationToken).ConfigureAwait(false);
        }
    }
}
