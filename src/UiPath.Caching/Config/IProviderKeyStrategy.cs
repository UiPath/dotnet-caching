namespace UiPath.Caching.Config;

/// <summary>A provider whose cache composes each key with a key strategy of its own before the key reaches the inner tier.</summary>
internal interface IProviderKeyStrategy
{
    ICacheKeyStrategy? ProviderKeyStrategy { get; }
}
