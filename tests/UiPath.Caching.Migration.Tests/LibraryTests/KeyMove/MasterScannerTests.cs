using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A scan of the masters is complete or it fails: every slot owned, every owner connected, and the slot map unchanged while it ran.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class MasterScannerTests(RedisContainerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_layout_that_leaves_slots_without_a_master_fails_the_scan()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        kit.Kit.Topology.Layout = (real, _) => new ClusterLayout([new MasterLayout(real.Masters[0].Endpoint, [new SlotRange(0, 100)], 0)]);

        var act = () => kit.Data.InspectStandardAsync(kit.Group, Ct);

        await act.Should().ThrowAsync<RedisException>().WithMessage("*101 of 16384*");
    }

    [Fact]
    public async Task A_master_that_is_not_connected_is_an_unavailable_owner_and_never_an_empty_one()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        await kit.SetAsync(MoveSide.Standard, "a", "k1");
        kit.Kit.Topology.Layout = (_, _) => new ClusterLayout([new MasterLayout(new DnsEndPoint("down.invalid", 6379), [new SlotRange(0, HashSlot.Count - 1)], 0)]);

        var act = () => kit.Data.InspectStandardAsync(kit.Group, Ct);

        await act.Should().ThrowAsync<RedisException>().WithMessage("*not connected*");
    }

    [Fact]
    public async Task A_slot_that_changes_owner_while_the_scan_ran_repeats_it_and_counts_the_repeat_once()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        await kit.SetAsync(MoveSide.Standard, "a", "k1");
        await kit.SetAsync(MoveSide.Standard, "b", "k2");
        kit.Kit.Topology.Layout = (real, n) => n == 2 ? Moved(real) : real;

        (await kit.Data.InspectStandardAsync(kit.Group, Ct)).Owned.Should().Be(2, "the counts of the first attempt are dropped with it");
        (await kit.Inventory.RunAsync(kit.Group, Ct))!.Residue.Values.Sum().Should().Be(0, "the inventory scans the in-place side");
    }

    [Fact]
    public async Task A_slot_map_that_never_settles_fails_after_the_attempts()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        kit.Kit.Topology.Layout = (real, n) => n % 2 == 0 ? Moved(real) : real;

        var act = () => kit.Data.InspectStandardAsync(kit.Group, Ct);

        await act.Should().ThrowAsync<RedisException>().WithMessage("*kept changing*");
    }

    [Fact]
    public async Task A_slot_in_migration_is_not_scanned_until_it_settles()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        await kit.SetAsync(MoveSide.Standard, "a", "k1");
        kit.Kit.Topology.Layout = (real, n) => n == 1 ? real.WithUnsettled([5]) : real;

        (await kit.Data.InspectStandardAsync(kit.Group, Ct)).Owned.Should().Be(1);
    }

    [Fact]
    public async Task The_attempts_are_apart_by_the_retry_delay()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var time = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var scanner = new MasterScanner(() => kit.Kit.Mux.GetServers(), kit.Kit.Topology, 0, string.Empty, time, TimeSpan.FromSeconds(5));
        kit.Kit.Topology.Layout = (real, n) => n == 2 ? Moved(real) : real;
        var attempts = 0;

        Task<int> Consume(IAsyncEnumerable<string> keys)
        {
            attempts++;
            return Task.FromResult(0);
        }

        var run = scanner.RunAsync(["nothing-*"], Consume, Ct);
        await TimeSteps.ArmedAsync(time);
        attempts.Should().Be(1, "the second attempt waits for the delay");
        time.Advance(TimeSpan.FromSeconds(5));
        await run;

        attempts.Should().Be(2);
    }

    [Theory]
    [InlineData("n:a:*", "n:b:*", false)]
    [InlineData("n:a:*", "n:*", true)]
    [InlineData("n:*", "n:a:*", true)]
    [InlineData("n:a:k", "n:a:*", true)]
    [InlineData("a*", "b*", false)]
    [InlineData("*", "b*", true)]
    [InlineData("n:a:k", "n:a:j", false)]
    [InlineData("app:~*~cache:*", "app:cache:*", false)]
    [InlineData("app:~2~*~cache:*", "app:cache:*", false)]
    [InlineData("app:~*~cache:*", "app:~1~*~cache:*", true)]
    [InlineData("lib:tenant\\[1\\]*", "lib:tenant-other:*", false)]
    [InlineData("lib:tenant\\[1\\]*", "lib:tenant[1]:x", true)]
    [InlineData("lib:a\\*b*", "lib:a*bc", true)]
    [InlineData("lib:a\\*b*", "lib:aab*", false)]
    public void Two_patterns_can_overlap_unless_their_literal_heads_differ(string first, string second, bool overlap) =>
        GlobPatterns.MayOverlap(first, second).Should().Be(overlap);

    [Fact]
    public async Task A_key_that_several_patterns_match_is_returned_once_and_disjoint_patterns_lose_none()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var scanner = new MasterScanner(() => kit.Kit.Mux.GetServers(), kit.Kit.Topology, 0, string.Empty, kit.Kit.Time, TimeSpan.Zero);
        await kit.SetAsync(MoveSide.Standard, "a", "k1");
        await kit.SetAsync(MoveSide.Standard, "a", "k2");
        await kit.SetAsync(MoveSide.Standard, "a", "k3");
        await kit.SetAsync(MoveSide.Standard, "b", "k4");
        var standard = kit.Space.PrefixOf(MoveSide.Standard);

        static async Task<List<string>> Collect(IAsyncEnumerable<string> keys)
        {
            var found = new List<string>();
            await foreach (var key in keys)
            {
                found.Add(key);
            }

            return found;
        }

        (await scanner.RunAsync([standard + "a:*", standard + "b:*"], Collect, Ct)).Should().HaveCount(4);
        (await scanner.RunAsync([standard + "*", standard + "a:*", standard + "*:k1"], Collect, Ct)).Should().HaveCount(4).And.OnlyHaveUniqueItems();
    }

    [Fact]
    public async Task Every_page_that_continues_a_cursor_waits_for_the_pace_and_no_key_is_lost()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var pace = new CountingScanPace();
        var scanner = new MasterScanner(() => kit.Kit.Mux.GetServers(), kit.Kit.Topology, 0, string.Empty, kit.Kit.Time, TimeSpan.Zero, pageSize: 100, pace: pace);
        for (var i = 0; i < 1200; i++)
        {
            await kit.SetAsync(MoveSide.Standard, "a", "k" + i);
        }

        static async Task<HashSet<string>> Collect(IAsyncEnumerable<string> keys)
        {
            var found = new HashSet<string>(StringComparer.Ordinal);
            await foreach (var key in keys)
            {
                found.Add(key);
            }

            return found;
        }

        (await scanner.RunAsync([kit.Space.PrefixOf(MoveSide.Standard) + "*"], Collect, Ct)).Should().HaveCount(1200);
        pace.Calls.Should().BeGreaterThanOrEqualTo(10, "1,200 keys at 100 a page take a dozen pages, and only the first one of the cursor goes without the pace");
    }

    private static ClusterLayout Moved(ClusterLayout real) => new(
        [new MasterLayout(real.Masters[0].Endpoint, [new SlotRange(0, HashSlot.Count - 2)], 0), new MasterLayout(new DnsEndPoint("other.invalid", 1), [new SlotRange(HashSlot.Count - 1, HashSlot.Count - 1)], 0)]);
}
