using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Answers its default without running the command, as a pipeline whose circuit is open.</summary>
internal sealed class RefusingResiliencePipeline : IResiliencePipeline
{
    public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
        new(defaultValue);
}
