namespace UiPath.Caching.Tests.Redis;

public sealed class RedisHashCacheDocumentationTests
{
    [Theory]
    [InlineData("IHashCache.cs", "GetItemAsync<T>")]
    [InlineData("IHashCacheOfT.cs", "GetItemAsync")]
    [InlineData("IHashCache.Read.cs", "GetMetadataAsync<T>")]
    [InlineData("IHashCacheOfT.Read.cs", "GetMetadataAsync")]
    [InlineData("IHashCache.Read.cs", "ContainsAsync<T>")]
    [InlineData("IHashCacheOfT.Read.cs", "ContainsAsync")]
    public void The_hash_apis_that_do_not_inspect_the_tag_document_that_limit(string file, string method)
    {
        var lines = File.ReadAllLines(Path.Combine(RepositoryRoot(), "src", "UiPath.Caching.Abstractions", file));
        var declaration = Array.FindIndex(lines, line => line.TrimStart().StartsWith("ValueTask<", StringComparison.Ordinal) &&
            line.Contains($" {method}(CacheKey cacheKey,", StringComparison.Ordinal));

        declaration.Should().BeGreaterThan(0);
        lines.Take(declaration).Reverse().TakeWhile(line => !string.IsNullOrWhiteSpace(line))
            .Should().Contain(line => line.Contains("<remarks>", StringComparison.Ordinal) && line.Contains("<c>_tags_</c>", StringComparison.Ordinal));
    }

    [Fact]
    public void The_batch_option_documents_the_tag_field_at_a_limit_of_one()
    {
        var root = RepositoryRoot();
        File.ReadAllLines(Path.Combine(root, "docs", "reference", "settings.md"))
            .Single(line => line.StartsWith("| `HashFieldBatchSize`", StringComparison.Ordinal))
            .Should().Contain("two fields");
        File.ReadAllLines(Path.Combine(root, "src", "UiPath.Caching", "Redis", "RedisCacheOptions.cs"))
            .Should().Contain(line => line.StartsWith("    /// <remarks>", StringComparison.Ordinal) && line.Contains("two fields", StringComparison.Ordinal));
    }

    private static string RepositoryRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "Directory.Packages.props")))
        {
            directory = directory.Parent;
        }

        directory.Should().NotBeNull("Directory.Packages.props should be findable by walking up from the test output directory");
        return directory!.FullName;
    }
}
