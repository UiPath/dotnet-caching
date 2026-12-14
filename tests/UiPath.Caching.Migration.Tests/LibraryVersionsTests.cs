using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests;

public class LibraryVersionsTests
{
    private const string OtherVersion = "0.0.0-other";

    [Fact]
    public void The_library_packages_of_this_build_carry_the_router_version() =>
        FluentActions.Invoking(LibraryVersions.Verify).Should().NotThrow();

    [Fact]
    public void The_router_refuses_to_start_beside_library_packages_of_another_version_and_names_each()
    {
        var core = LibraryVersions.VersionOf(typeof(RedisCacheOptions).Assembly);
        var queue = LibraryVersions.VersionOf(typeof(QueueCacheFactory).Assembly);
        using var other = LibraryVersions.PretendOwnVersion(OtherVersion);

        FluentActions.Invoking(() => new ServiceCollection().AddCachingRouter(new ConfigurationBuilder().Build(), _ => { }))
            .Should().Throw<InvalidOperationException>()
            .WithMessage($"UiPath.Caching.Migration {OtherVersion} needs every UiPath.Caching package at {OtherVersion}, but loaded UiPath.Caching {core}, UiPath.Caching.Queue {queue}. Update every UiPath.Caching package to the same version.");
    }

    [Theory]
    [InlineData("4.0.0", "4.0.0")]
    [InlineData("4.0.0-alpha.2", "4.0.0-alpha.2")]
    [InlineData(null, "4.0.0")]
    [InlineData("4.0.0", null)]
    [InlineData(null, null)]
    public void A_matching_or_unknown_version_starts(string? own, string? loaded) =>
        FluentActions.Invoking(() => LibraryVersions.Verify(own, [("UiPath.Caching", loaded)])).Should().NotThrow();

    [Theory]
    [InlineData("4.0.0", "4.0.0-alpha.1")]
    [InlineData("4.0.0-alpha.2", "4.0.0-alpha.1")]
    [InlineData("4.0.1", "4.0.0")]
    public void Another_version_of_one_library_package_refuses_to_start_and_names_only_that_one(string own, string loaded) =>
        FluentActions.Invoking(() => LibraryVersions.Verify(own, [("UiPath.Caching", own), ("UiPath.Caching.Queue", loaded)]))
            .Should().Throw<InvalidOperationException>()
            .WithMessage($"UiPath.Caching.Migration {own} needs every UiPath.Caching package at {own}, but loaded UiPath.Caching.Queue {loaded}.*");

    [Theory]
    [InlineData("4.0.0+0123abc", "4.0.0")]
    [InlineData("4.0.0-alpha.2", "4.0.0-alpha.2")]
    [InlineData(null, null)]
    public void The_package_version_drops_the_build_metadata(string? informational, string? package) =>
        LibraryVersions.Package(informational).Should().Be(package);
}
