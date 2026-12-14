using System.Collections.Concurrent;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Polly;

internal sealed class ResiliencePipelineWrapper(ResiliencePipelineFactory factory, string? scope) : IResiliencePipeline
{
    // One typed map per result type: a lookup neither boxes the default nor allocates a factory closure.
    private readonly ConcurrentDictionary<Type, object> _pipelinesByType = new();

    // Reads only: abandoning a write or an SPOP would lose data.
    private readonly bool _abandonOnCancellation = string.Equals(scope, ResiliencePipelineNames.Read, StringComparison.Ordinal);

    // Polly's timeout is cooperative, and the Redis client takes no token.
    public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
    {
        var pipeline = GetPipeline(defaultValue);
        return _abandonOnCancellation
            ? pipeline.ExecuteAsync(static (callback, token) => CancellationRace<TResult>.Run(callback(token), token), callback, cancellationToken)
            : pipeline.ExecuteAsync(callback, cancellationToken);
    }

    public ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default)
    {
        var pipeline = GetPipeline(defaultValue);
        // Boxed once: Polly copies its state into each strategy's async state machine, where a wide struct costs more than this.
        var call = new Call<TResult, TState>(callback, state);
        return _abandonOnCancellation
            ? pipeline.ExecuteAsync(static (call, token) => CancellationRace<TResult>.Run(call.Invoke(token), token), call, cancellationToken)
            : pipeline.ExecuteAsync(static (call, token) => call.Invoke(token), call, cancellationToken);
    }

    private ResiliencePipeline<TResult> GetPipeline<TResult>(TResult defaultValue)
    {
        var pipelines = (ConcurrentDictionary<DefaultValue<TResult>, ResiliencePipeline<TResult>>)_pipelinesByType.GetOrAdd(
            typeof(TResult),
            static _ => new ConcurrentDictionary<DefaultValue<TResult>, ResiliencePipeline<TResult>>());
        return pipelines.GetOrAdd(
            new DefaultValue<TResult>(defaultValue),
            static (key, state) => state.Factory.Create(state.Scope, key.Value),
            (Factory: factory, Scope: scope));
    }

    // Wrapped so a null default can still key the map.
    private readonly record struct DefaultValue<TResult>(TResult Value);

    private sealed class Call<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state)
    {
        public ValueTask<TResult> Invoke(CancellationToken token) => callback(state, token);
    }
}
