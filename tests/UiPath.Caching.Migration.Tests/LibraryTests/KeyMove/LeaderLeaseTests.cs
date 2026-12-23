using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class LeaderLeaseTests(RedisContainerFixture fixture)
{
    private const string LeaseLoopFrame = "RunLeasesAsync";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task One_node_holds_the_lease_at_a_time_and_the_key_carries_the_library_prefix(bool useScripts)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts);
        var key = kit.Names.Lead(kit.Group);
        var first = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);
        var second = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);

        (await first.TryHoldAsync()).Should().BeTrue();
        (await second.TryHoldAsync()).Should().BeFalse();

        key.ToString().Should().Be($"{StateKit.Library}mg:{{{kit.Group}}}:lead");
        first.HoldsLease.Should().BeTrue();
        second.HoldsLease.Should().BeFalse();
        await first.ReleaseAsync();
        first.HoldsLease.Should().BeFalse();
        (await second.TryHoldAsync()).Should().BeTrue();
        await second.ReleaseAsync();
    }

    [Fact]
    public async Task The_term_of_a_lease_grows_only_when_it_is_taken_anew()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var lease = new LeaderLease(kit.Scripts, kit.Names.Lead(kit.Group), kit.Options, kit.Time);

        await lease.TryHoldAsync();
        await lease.TryHoldAsync();
        var renewed = lease.Term;
        await lease.ReleaseAsync();
        await lease.TryHoldAsync();

        (renewed, lease.Term).Should().Be((1, 2));
        await lease.ReleaseAsync();
    }

    [Fact]
    public async Task A_lease_that_Redis_no_longer_holds_is_taken_as_a_new_term()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var key = kit.Names.Lead(kit.Group);
        var lease = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);
        await lease.TryHoldAsync();
        await kit.Mux.GetDatabase().KeyDeleteAsync(key);

        await lease.TryHoldAsync();

        lease.Term.Should().Be(2);
        await lease.ReleaseAsync();
    }

    [Fact]
    public async Task A_lease_that_runs_out_while_the_request_is_on_its_way_is_taken_as_a_new_term()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var key = kit.Names.Lead(kit.Group);
        var real = kit.Mux.GetDatabase();
        var expire = false;
        var database = InterceptingProxy.Wrap(real, (method, _) =>
        {
            if (expire && method.Name == nameof(IDatabase.ScriptEvaluateAsync))
            {
                expire = false;
                kit.Time.Advance(kit.Options.LeaseTtl);
                real.KeyDelete(key);
            }

            return InterceptingProxy.Proceed;
        });
        var lease = new LeaderLease(new MoveScripts(database, true, fixture.ServerVersion), key, kit.Options, kit.Time);
        await lease.TryHoldAsync();
        expire = true;

        await lease.TryHoldAsync();

        expire.Should().BeFalse("the lease ran out after the request was sent");
        lease.Term.Should().Be(2);
        await lease.ReleaseAsync();
    }

    [Fact]
    public async Task A_node_whose_lease_loop_is_stopped_gives_up_its_lease_and_takes_none_while_the_clock_runs()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await kit.InitAsync("a");
        var cache = new KeyMoveCache("a", kit.Group, true, false, false, null, "l:a:*", k => "l:a:" + k, k => k, "n:a:*", k => "n:a:" + k, k => k);
        var setup = new KeyMoveSetup(
            [new GroupRegistration(kit.Group, true, true, ["a"])],
            new IntFlagStageSource((_, _, _) => ValueTask.FromResult(1)),
            new RegisteredGroupFacts([cache]),
            new FakeKeySpace(StateKit.Library, StateKit.Library),
            new FakeMoveClaim(),
            StateKit.Library)
        {
            Caches = [cache],
        };
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        var time = new LeaseLoopGate(kit.Time);
        var node = new KeyMoveNode(setup, time);
        var other = new LeaderLease(kit.Scripts, kit.Names.Lead(kit.Group), kit.Options, kit.Time);
        try
        {
            await node.StopLeasesAsync();
            await node.StartAsync(connector, string.Empty, null, null, TestContext.Current.CancellationToken);
            await time.Entered.WaitAsync(TestContext.Current.CancellationToken);

            var stopping = node.StopLeasesAsync();

            stopping.IsCompleted.Should().BeFalse("the loop is still taking the lease, and the stop waits for it");
            time.Open.Set();
            await stopping;
            (await other.TryHoldAsync()).Should().BeTrue("the stopped loop has ended and released the lease it took");

            kit.Time.Advance(kit.Options.LeaseRenewInterval * 3);
            await node.StopLeasesAsync();
            (await node.HoldLeaseAsync(kit.Group)).Should().BeFalse("the other node still holds the lease on the key the node uses");
            await other.ReleaseAsync();
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            (await other.TryHoldAsync()).Should().BeFalse("no loop of the node ran while the clock passed the renewal");
            await node.StopAsync();
            await node.StopLeasesAsync();
        }
        finally
        {
            time.Open.Set();
            await node.StopAsync();
            await node.ReleaseLeaseAsync(kit.Group);
            await other.ReleaseAsync();
        }
    }

    [Fact]
    public async Task A_holder_that_cannot_renew_stops_writing_when_the_time_it_could_rely_on_runs_out()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var lease = new LeaderLease(kit.Scripts, kit.Names.Lead(kit.Group), kit.Options, kit.Time);
        await lease.TryHoldAsync();

        kit.Time.Advance(TimeSpan.FromSeconds(29));
        lease.HoldsLease.Should().BeTrue();
        await lease.TryHoldAsync();
        kit.Time.Advance(TimeSpan.FromSeconds(29));
        lease.HoldsLease.Should().BeTrue("the renewal bought another lifetime");

        kit.Time.Advance(TimeSpan.FromSeconds(2));

        lease.HoldsLease.Should().BeFalse();
        await lease.ReleaseAsync();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_holder_whose_lease_expired_on_the_server_learns_it_when_another_node_has_taken_it(bool useScripts)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, LeaseTtl = TimeSpan.FromMinutes(1) });
        var key = kit.Names.Lead(kit.Group);
        var stalled = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);
        var other = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);
        await stalled.TryHoldAsync();

        await kit.Db.KeyDeleteAsync(key);
        (await other.TryHoldAsync()).Should().BeTrue();

        (await stalled.TryHoldAsync()).Should().BeFalse();
        stalled.HoldsLease.Should().BeFalse();
        await other.ReleaseAsync();
    }

    [Fact]
    public async Task The_loop_takes_the_lease_renews_it_every_ten_seconds_and_releases_it_when_stopped()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        var key = kit.Names.Lead(kit.Group);
        var lease = new LeaderLease(kit.Scripts, key, kit.Options, kit.Time);
        using var stop = new CancellationTokenSource();
        var loop = lease.RunAsync(stop.Token);
        await TimeSteps.ArmedAsync(kit.Time);
        lease.HoldsLease.Should().BeTrue();

        // A renewal is seen by the key coming back after it was deleted behind the loop's back.
        await kit.Db.KeyDeleteAsync(key);
        await TimeSteps.AdvanceArmedAsync(kit.Time, TimeSpan.FromSeconds(9));
        (await kit.Db.KeyExistsAsync(key)).Should().BeFalse("ten seconds have not passed");
        await TimeSteps.AdvanceArmedAsync(kit.Time, TimeSpan.FromSeconds(1));
        await TimeSteps.ArmedAsync(kit.Time);
        (await kit.Db.KeyExistsAsync(key)).Should().BeTrue();

        await stop.CancelAsync();
        await loop;
        (await kit.Db.KeyExistsAsync(key)).Should().BeFalse();
        lease.HoldsLease.Should().BeFalse();
    }

    private sealed class LeaseLoopGate(TimeProvider inner) : TimeProvider
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _blocked;

        public ManualResetEventSlim Open { get; } = new();

        public Task Entered => _entered.Task;

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp()
        {
            // The first take of the node's lease loop stops here until the row opens the gate.
            if (Environment.StackTrace.Contains(LeaseLoopFrame, StringComparison.Ordinal) && Interlocked.Exchange(ref _blocked, 1) == 0)
            {
                _entered.TrySetResult();
                Open.Wait();
            }

            return inner.GetTimestamp();
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => inner.CreateTimer(callback, state, dueTime, period);
    }
}
