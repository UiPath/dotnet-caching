using System.Collections.Concurrent;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Polly;

/// <param name="strategiesEnabled">False leaves the predefined read and write pipelines out. A pipeline of another name goes by its own settings.</param>
internal sealed class ResiliencePipelineProvider(ResiliencePipelineFactory factory, ResiliencePipelineRegistry registry, bool strategiesEnabled = true) : IResiliencePipelineProvider
{
    private readonly ConcurrentDictionary<string, IResiliencePipeline> _pipelines = new(StringComparer.Ordinal);

    public IResiliencePipeline Get(string? name) =>
        !string.IsNullOrEmpty(name) && registry.Contains(name) && (strategiesEnabled || name is not (ResiliencePipelineNames.Read or ResiliencePipelineNames.Write))
            ? _pipelines.GetOrAdd(name, scope => new ResiliencePipelineWrapper(factory, scope))
            : EmptyResiliencePipeline.Instance;
}
