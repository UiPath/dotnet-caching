namespace UiPath.Caching.Migration.Tests.Support;

// CacheKey.DefaultCasing is process wide and every AddCaching build sets it from its options, so a test that needs one casing runs with no other test.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class CacheKeyCasingCollection : ICollectionFixture<RedisFixture>
{
    public const string Name = "CacheKeyDefaultCasing";
}
