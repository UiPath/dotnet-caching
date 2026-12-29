using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.ExceptionExtensions;

namespace UiPath.Caching.Tests;

public class MultilayerSetCacheTests
{
    private static readonly string[] TwoItems = ["b", "c"];
    private static readonly string[] ThreeItems = ["a", "b", "c"];
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Configured_default_reaches_L2_as_the_write_deadline()
    {
        var now = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var l2 = Substitute.For<ISetCache>();
        var options = new InMemoryRedisQueueCacheOptions { DefaultExpiration = TimeSpan.FromMinutes(7) };
        var sut = new MultilayerSetCache(KnownCacheProviderNames.InMemoryRedis, l2, MemoryFactory(), new SystemJsonByteSerializerProxy(), options, new FakeTimeProvider(now));

        await sut.AddAsync("k", "x", (CachePolicy?)null, Ct);
        await sut.AddAsync("k", (IEnumerable<string>)["y"], (CachePolicy?)null, Ct);

        await l2.Received(1).AddAsync<string>("k", Arg.Is<IEnumerable<string>>(i => i.Single() == "x"), now.AddMinutes(7), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
        await l2.Received(1).AddAsync<string>("k", Arg.Is<IEnumerable<string>>(i => i.Single() == "y"), now.AddMinutes(7), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
        await l2.DidNotReceive().AddAsync<string>("k", Arg.Any<string>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    /// <summary>A policy lifetime still wins, and with neither the inner cache resolves it as before.</summary>
    [Fact]
    public async Task Without_a_configured_default_L2_resolves_the_lifetime()
    {
        var (sut, l2) = CreateSut();
        var policy = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(3) };

        await sut.AddAsync("k", "x", policy, Ct);
        await sut.AddAsync("k", "x", (CachePolicy?)null, Ct);

        await l2.Received(2).AddAsync<string>("k", "x", Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
        await l2.DidNotReceiveWithAnyArgs().AddAsync<string>("k", Arg.Any<IEnumerable<string>>(), Arg.Any<DateTimeOffset>(), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Deadlines_are_computed_on_the_injected_clock()
    {
        var now = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var l2 = Substitute.For<ISetCache>();
        var clock = new FakeTimeProvider(now);
        var sut = new MultilayerSetCache(KnownCacheProviderNames.InMemoryRedis, l2, new MemoryCacheFactory(clock, NullLoggerFactory.Instance), new SystemJsonByteSerializerProxy(), new InMemoryRedisQueueCacheOptions(), clock);

        await sut.AddAsync("k", (IEnumerable<string>)["x"], TimeSpan.FromHours(1), (CachePolicy?)null, Ct);

        await l2.Received(1).AddAsync<string>("k", Arg.Any<IEnumerable<string>>(), now.AddHours(1), Arg.Any<CachePolicy?>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public void Name_reflects_provider()
    {
        var (sut, _) = CreateSut();
        sut.Name.Should().Be("InMemoryRedis");
    }

    [Fact]
    public async Task Members_are_served_from_L1_after_first_fetch()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a", "b");

        var first = await sut.MembersAsync<string>("k", token: Ct);
        var second = await sut.MembersAsync<string>("k", token: Ct);

        first.Should().BeEquivalentTo("a", "b");
        second.Should().BeEquivalentTo("a", "b");
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Add_writes_through_into_the_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a");
        l2.AddAsync<string>(default, default(string)!, default, Ct).ReturnsForAnyArgs(_ => true);

        await sut.MembersAsync<string>("k", token: Ct);              // primes L1
        await sut.AddAsync("k", "b", token: Ct);                     // must patch L1, not evict it
        var members = await sut.MembersAsync<string>("k", token: Ct); // must be served from L1

        members.Should().BeEquivalentTo("a", "b");
        (await sut.ContainsItemAsync("k", "b", Ct)).Should().BeTrue();
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Add_many_writes_through_into_the_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a");
        // The batch overloads normalize into the DateTimeOffset one before hitting L2.
        l2.AddAsync<string>(default, default!, default(DateTimeOffset), default, Ct).ReturnsForAnyArgs(_ => 2L);

        await sut.MembersAsync<string>("k", token: Ct);              // primes L1
        await sut.AddAsync("k", (IEnumerable<string>)TwoItems, (CachePolicy?)null, Ct);
        var members = await sut.MembersAsync<string>("k", token: Ct);

        members.Should().BeEquivalentTo("a", "b", "c");
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Add_does_not_create_a_partial_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a", "b");
        l2.AddAsync<string>(default, default(string)!, default, Ct).ReturnsForAnyArgs(_ => true);

        await sut.AddAsync("k", "b", token: Ct);                     // no snapshot cached: must not create one
        var members = await sut.MembersAsync<string>("k", token: Ct); // must fetch the whole set from L2

        members.Should().BeEquivalentTo("a", "b");
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Pop_removes_the_popped_value_from_the_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a", "b");
        l2.PopAsync<string>(default, default, Ct).ReturnsForAnyArgs<string?>(_ => "a");

        await sut.MembersAsync<string>("k", token: Ct);              // primes L1
        var popped = await sut.PopAsync<string>("k", token: Ct);
        var members = await sut.MembersAsync<string>("k", token: Ct); // must be served from the patched L1

        popped.Should().Be("a");
        members.Should().BeEquivalentTo("b");
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Theory]
    [InlineData("add")]
    [InlineData("add many")]
    [InlineData("pop")]
    [InlineData("pop count")]
    public async Task A_write_cancelled_in_the_inner_cache_drops_the_local_snapshot(string call)
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a");
        using var cancelSource = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var token = cancelSource.Token;
        Exception CancelledByTheCaller()
        {
            cancelSource.Cancel();
            return new OperationCanceledException(token);
        }

        l2.AddAsync<string>(default, default(string)!, default, Ct).ThrowsAsyncForAnyArgs(_ => CancelledByTheCaller());
        l2.AddAsync<string>(default, default(IEnumerable<string>)!, default, Ct).ThrowsAsyncForAnyArgs(_ => CancelledByTheCaller());
        l2.PopAsync<string>(default, default, Ct).ThrowsAsyncForAnyArgs(_ => CancelledByTheCaller());
        l2.PopAsync<string>(default, default, default, Ct).ThrowsAsyncForAnyArgs(_ => CancelledByTheCaller());
        await sut.MembersAsync<string>("k", token: Ct);              // primes L1
        Func<Task> act = call switch
        {
            "add" => async () => await sut.AddAsync("k", "b", token: token),
            "add many" => async () => await sut.AddAsync("k", (IEnumerable<string>)TwoItems, (CachePolicy?)null, token),
            "pop" => async () => await sut.PopAsync<string>("k", token: token),
            "pop count" => async () => await sut.PopAsync<string>("k", 2, token: token),
            _ => throw new ArgumentOutOfRangeException(nameof(call)),
        };

        await act.Should().ThrowAsync<OperationCanceledException>();
        await sut.MembersAsync<string>("k", token: Ct);

        await l2.ReceivedWithAnyArgs(2).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task RemoveItem_removes_the_value_from_the_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a", "b");
        l2.RemoveItemAsync<string>(default, default!, Ct).ReturnsForAnyArgs(_ => true);

        await sut.MembersAsync<string>("k", token: Ct);              // primes L1
        await sut.RemoveItemAsync("k", "a", Ct);
        var members = await sut.MembersAsync<string>("k", token: Ct);

        members.Should().BeEquivalentTo("b");
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Remove_evicts_the_local_snapshot()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a");
        l2.RemoveAsync<string>(default, Ct).ReturnsForAnyArgs(_ => true);

        await sut.MembersAsync<string>("k", token: Ct);   // primes L1
        await sut.RemoveAsync<string>("k", Ct);
        await sut.MembersAsync<string>("k", token: Ct);   // must re-read from L2

        await l2.ReceivedWithAnyArgs(2).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task ContainsItem_Count_and_Contains_use_L1_when_cached()
    {
        var (sut, l2) = CreateSut();
        SetupMembers(l2, "a", "b");

        await sut.MembersAsync<string>("k", token: Ct);   // primes L1

        (await sut.ContainsItemAsync("k", "a", Ct)).Should().BeTrue();
        (await sut.CountAsync<string>("k", Ct)).Should().Be(2);
        (await sut.ContainsAsync<string>("k", Ct)).Should().BeTrue();

        await l2.DidNotReceiveWithAnyArgs().ContainsItemAsync<string>(default, default!, Ct);
        await l2.DidNotReceiveWithAnyArgs().CountAsync<string>(default, Ct);
    }

    [Fact]
    public async Task Reads_fall_through_to_inner_when_not_cached()
    {
        var (sut, l2) = CreateSut();
        l2.CountAsync<string>(default, Ct).ReturnsForAnyArgs(_ => 7L);

        (await sut.CountAsync<string>("k", Ct)).Should().Be(7);
        await l2.ReceivedWithAnyArgs(1).CountAsync<string>(default, Ct);
    }

    [Fact]
    public async Task Disconnected_add_with_local_only_writes_to_L1_and_skips_inner()
    {
        var (sut, l2) = CreateMonitoredSut(connected: false, useLocalOnlyWhenDisconnected: true);

        (await sut.AddAsync("k", "x", token: Ct)).Should().BeTrue();
        (await sut.MembersAsync<string>("k", token: Ct)).Should().BeEquivalentTo("x");
        (await sut.ContainsItemAsync("k", "x", Ct)).Should().BeTrue();

        await l2.DidNotReceiveWithAnyArgs().AddAsync<string>(default, default(string)!, default, Ct);
        await l2.DidNotReceiveWithAnyArgs().MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Disconnected_pop_and_remove_with_local_only_operate_on_L1()
    {
        var (sut, l2) = CreateMonitoredSut(connected: false, useLocalOnlyWhenDisconnected: true);
        await sut.AddAsync("k", (IEnumerable<string>)ThreeItems, (CachePolicy?)null, Ct);

        var popped = await sut.PopAsync<string>("k", token: Ct);
        ThreeItems.Should().Contain(popped!);
        (await sut.RemoveItemAsync("k", ThreeItems.First(v => v != popped), Ct)).Should().BeTrue();
        (await sut.CountAsync<string>("k", Ct)).Should().Be(1);

        await l2.DidNotReceiveWithAnyArgs().PopAsync<string>(default, default, Ct);
        await l2.DidNotReceiveWithAnyArgs().RemoveItemAsync<string>(default, default!, Ct);
    }

    [Fact]
    public async Task Disconnected_removal_with_local_only_answers_true_only_for_a_set_it_held()
    {
        var (sut, l2) = CreateMonitoredSut(connected: false, useLocalOnlyWhenDisconnected: true);
        await sut.AddAsync("k", (IEnumerable<string>)ThreeItems, (CachePolicy?)null, Ct);

        (await sut.RemoveAsync<string>("k", Ct)).Should().BeTrue();
        (await sut.RemoveAsync<string>("k", Ct)).Should().BeFalse("Redis was not asked and may hold the set");

        await l2.DidNotReceiveWithAnyArgs().RemoveAsync<string>(default, Ct);
    }

    [Fact]
    public async Task Disconnected_read_without_local_only_evicts_the_snapshot_and_returns_default()
    {
        var (sut, l2) = CreateMonitoredSut(connected: true, useLocalOnlyWhenDisconnected: false);
        SetupMembers(l2, "a");

        await sut.MembersAsync<string>("k", token: Ct);   // primes L1 while connected
        ((IConnectionState)l2).IsConnected.Returns(false);

        (await sut.MembersAsync<string>("k", token: Ct)).Should().BeEmpty();
        await l2.ReceivedWithAnyArgs(1).MembersAsync<string>(default, default, Ct);
    }

    [Fact]
    public async Task Disconnected_without_local_only_still_writes_through_to_inner()
    {
        var (sut, l2) = CreateMonitoredSut(connected: false, useLocalOnlyWhenDisconnected: false);
        l2.AddAsync<string>(default, default(string)!, default, Ct).ReturnsForAnyArgs(_ => true);

        (await sut.AddAsync("k", "x", token: Ct)).Should().BeTrue();

        await l2.ReceivedWithAnyArgs(1).AddAsync<string>(default, default(string)!, default, Ct);
    }

    private static MemoryCacheFactory MemoryFactory() => new(new ManualTimeProvider(), NullLoggerFactory.Instance);

    // The inner (L2) is always a real store; the InMemory and InMemoryRedis providers differ only in
    // what they pass as L2. A substitute stands in for it here.
    private static (MultilayerSetCache Sut, ISetCache L2) CreateSut()
    {
        var l2 = Substitute.For<ISetCache>();
        var sut = new MultilayerSetCache(
            KnownCacheProviderNames.InMemoryRedis,
            l2,
            MemoryFactory(),
            new SystemJsonByteSerializerProxy(),
            new InMemoryRedisQueueCacheOptions { LocalMaxExpiration = TimeSpan.FromMinutes(5) },
            new ManualTimeProvider());
        return (sut, l2);
    }

    private static void SetupMembers(ISetCache l2, params string?[] members)
    {
        IReadOnlyCollection<string?> snapshot = [.. members];
        l2.MembersAsync<string>(default, default, Ct)
            .ReturnsForAnyArgs<IReadOnlyCollection<string?>>(_ => snapshot);
    }

    // Inner implementing IConnectionState is picked up by the connection monitor, mirroring how
    // MultilayerCacheBase resolves the monitor from its inner cache.
    private static (MultilayerSetCache Sut, ISetCache L2) CreateMonitoredSut(bool connected, bool useLocalOnlyWhenDisconnected)
    {
        var l2 = Substitute.For<ISetCache, IConnectionState>();
        ((IConnectionState)l2).IsConnected.Returns(connected);
        var options = new InMemoryRedisQueueCacheOptions
        {
            LocalMaxExpiration = TimeSpan.FromMinutes(5),
            ConnectionMonitorEnabled = true,
            UseLocalOnlyWhenDisconnected = useLocalOnlyWhenDisconnected,
            LocalMaxExpirationDisconnected = TimeSpan.FromSeconds(30),
        };
        var sut = new MultilayerSetCache(
            KnownCacheProviderNames.InMemoryRedis,
            l2,
            MemoryFactory(),
            new SystemJsonByteSerializerProxy(),
            options,
            new ManualTimeProvider());
        return (sut, l2);
    }
}
