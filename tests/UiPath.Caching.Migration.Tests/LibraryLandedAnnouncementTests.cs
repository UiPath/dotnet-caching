using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Migration.Tests;

public sealed class LibraryLandedAnnouncementTests : RouterTestBase
{
    private const string Group = "g";

    [Theory]
    [InlineData(true, nameof(PeerChangeKinds.Write))]
    [InlineData(false, nameof(PeerChangeKinds.Removal))]
    public async Task A_change_noted_while_the_connection_is_down_tells_the_peers_of_its_key_once_it_lands(bool writes, string told)
    {
        var store = new FakeMigrationCache(Clock) { NoteWindow = TimeSpan.FromSeconds(30) };
        var cutover = TestSettings.Of(_ => true, Clock, groups: Group);
        var time = new SignalingTimeProvider(Clock);
        var core = new RouterCore(time, TestSettings.Of(_ => true, Clock, groups: Group), NullLogger.Instance);
        core.AddPolled(cutover);
        core.Cutovers = new CutoverCoordinator(core, cutover, null, null, TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix };
        core.WriteFormats = new WriteFormatSelector(TestSettings.Of<string?>(_ => null), core.Cutovers, NullLogger.Instance);
        var cache = new RoutedCache<Item>(core, new RouterCacheRegistration<Item> { Name = CacheName, Group = Group, Source = new FakeBackend(Store, Clock), RedisKey = key => key });
        var router = new Router(core, [(CacheName, typeof(Item), cache)]);
        core.UseLibrary(_ => Task.FromResult(Parts(store) with { Connection = new FakeConnection { IsConnected = false } }));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        TestSettings.Refresh(cutover);
        core.Cutovers.EvaluateCutovers();

        cache.StoredFills!.Add("k", won: true);
        (writes ? await cache.SetAsync("k", new Item("v"), default, Ct) : await cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);
        cache.StoredFills.Count.Should().Be(1, "the change has not landed");

        var landed = store.Landed.Should().ContainSingle().Subject;
        landed.Should().NotBeNull("the router gives the cache a way to tell the peers");
        var before = Bus.Events.Count;

        await landed!();

        Bus.Events.Skip(before).Should().ContainSingle(e => e.Type == KnownEventTypes.CacheRemoved, "the removal of the key reaches the other nodes").Which.Key.Should().Be("k");
        PeerChanges.Of(Bus.Events[^1]).ToString().Should().Be(told);
        cache.StoredFills.Count.Should().Be(0, "the change replaced what the fill had stored");
        await time.AdvanceUntilAsync(router.DisposeAsync().AsTask(), TimeSpan.FromSeconds(1), Ct);
    }
}
