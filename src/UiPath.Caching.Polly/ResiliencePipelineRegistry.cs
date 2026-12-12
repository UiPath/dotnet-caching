namespace UiPath.Caching.Polly;

/// <summary>Tracks the pipeline names registered through <see cref="CachingBuilderExtensions.AddResiliencePipeline"/>, including the predefined read and write ones; any other name resolves to the no-op pipeline.</summary>
internal sealed class ResiliencePipelineRegistry
{
    private readonly HashSet<string> _names = [with(StringComparer.Ordinal)];

    public void Add(string name) => _names.Add(name);

    public bool Contains(string name) => _names.Contains(name);
}
