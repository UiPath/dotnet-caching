namespace UiPath.Caching.Logging;

/// <summary>Hands the wrapped policy the base provider name, so a policy written for <c>InMemoryRedis</c> keeps masking the keys of its flavors.</summary>
internal sealed class BaseNameMaskingPolicy(IKeyMaskingPolicy inner, string baseName) : IKeyMaskingPolicy
{
    public static IKeyMaskingPolicy? For(IKeyMaskingPolicy? policy, string baseName) =>
        policy is null or NullKeyMaskingPolicy ? policy : new BaseNameMaskingPolicy(policy, baseName);

    public bool ShouldMask(in MaskingContext context) =>
        inner.ShouldMask(new MaskingContext(context.Key, context.ValueType, baseName));
}
