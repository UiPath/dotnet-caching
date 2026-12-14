namespace UiPath.Caching.Tests.Redis;

/// <summary>Redis tests that measure allocated bytes, run alone as <see cref="AllocationCollection"/> does, with the same fixture.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class RedisAllocationCollection : ICollectionFixture<RedisContainerFixture>
{
    public const string Name = "RedisAllocation";
}
