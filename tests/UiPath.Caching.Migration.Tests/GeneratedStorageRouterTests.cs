using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

/// <summary><see cref="GeneratedValue{T}.Storage"/> through the key move router: a memory-only value stays in the router's local tier, and a value with no storage is written to no instance.</summary>
public sealed class GeneratedStorageRouterTests : RouterTestBase
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    [Theory]
    [InlineData(GeneratedStorage.Both, true, 1)]
    [InlineData(GeneratedStorage.MemoryOnly, false, 1)]
    [InlineData(GeneratedStorage.None, false, 2)]
    public async Task The_router_follows_the_storage(GeneratedStorage storage, bool written, int runs)
    {
        var node = NewNode(useLibrary: _ => true, localCap: TimeSpan.FromMinutes(1));
        var cache = (ICache<Item>)node.Cache;
        var calls = 0;
        Task<GeneratedValue<Item>> Generate(CancellationToken token)
        {
            calls++;
            return Task.FromResult(new GeneratedValue<Item>(new Item("v"), Clock.GetUtcNow() + Life) { Storage = storage });
        }

        (await cache.GetOrAddWithExpirationAsync("k", Generate, Ct)).Should().Be(new Item("v"));
        (await cache.GetOrAddWithExpirationAsync("k", Generate, Ct)).Should().Be(new Item("v"));

        calls.Should().Be(runs);
        var writes = node.SourceBackend.Writes + node.SourceBackend.FillCalls + node.LibraryBackend.Writes + node.LibraryBackend.FillCalls;
        (writes > 0).Should().Be(written);
        if (storage == GeneratedStorage.MemoryOnly)
        {
            node.IsLocal("k").Should().BeTrue("a memory-only value is kept in the router's local tier");
        }
    }

    [Fact]
    public async Task The_router_refuses_an_undefined_storage()
    {
        var node = NewNode(useLibrary: _ => true, localCap: TimeSpan.FromMinutes(1));
        var cache = (ICache<Item>)node.Cache;

        var act = async () => await cache.GetOrAddWithExpirationAsync("k", _ => Task.FromResult(new GeneratedValue<Item>(new Item("v")) { Storage = (GeneratedStorage)3 }), Ct);

        (await act.Should().ThrowAsync<ArgumentOutOfRangeException>()).Which.ParamName.Should().Be("storage");
        (node.SourceBackend.Writes + node.SourceBackend.FillCalls + node.LibraryBackend.Writes + node.LibraryBackend.FillCalls).Should().Be(0);
    }
}
