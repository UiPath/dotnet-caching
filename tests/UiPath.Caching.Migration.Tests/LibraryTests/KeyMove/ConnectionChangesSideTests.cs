using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class ConnectionChangesSideTests
{
    [Fact]
    public void An_event_is_counted_for_its_side_and_in_the_combined_counter()
    {
        var src = new EventCountingMultiplexer();
        var dst = new EventCountingMultiplexer();
        using var changes = new ConnectionChanges(src.Multiplexer, dst.Multiplexer);
        var (total, srcMark, dstMark) = (changes.Current, changes.SourceCurrent, changes.DestinationCurrent);

        changes.Observe(RecordSide.Dst);

        changes.Current.Should().Be(total + 1);
        changes.ChangedSince(RecordSide.Dst, dstMark).Should().BeTrue();
        changes.ChangedSince(RecordSide.Src, srcMark).Should().BeFalse();
        changes.ChangedSince(total).Should().BeTrue();
    }

    [Fact]
    public void A_dedicated_multiplexer_is_counted_for_the_side_it_serves_and_detached_with_the_counter()
    {
        var src = new EventCountingMultiplexer();
        var dst = new EventCountingMultiplexer();
        var dedicated = new EventCountingMultiplexer();
        var changes = new ConnectionChanges(src.Multiplexer, dst.Multiplexer);

        changes.Watch(dedicated.Multiplexer, RecordSide.Src);
        dedicated.Attached.Should().Be(1);
        changes.Dispose();

        dedicated.Attached.Should().Be(0);
    }

    [Fact]
    public async Task A_new_client_id_counts_as_a_restore_for_that_side_even_without_connection_events()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var source = new EventCountingMultiplexer();
        var destination = new EventCountingMultiplexer();
        using var changes = new ConnectionChanges(source.Multiplexer, destination.Multiplexer);
        var src = Substitute.For<IServer>();
        var dst = Substitute.For<IServer>();
        var endpoint = new DnsEndPoint("redis", 6379);
        src.EndPoint.Returns(endpoint);
        dst.EndPoint.Returns(endpoint);
        src.ExecuteAsync("CLIENT", "ID").Returns(_ => RedisResult.Create(7));
        dst.ExecuteAsync("CLIENT", "ID").Returns(_ => RedisResult.Create(7 + clock.GetUtcNow().ToUnixTimeSeconds()));
        var ct = TestContext.Current.CancellationToken;

        await changes.SampleClientIdAsync(RecordSide.Src, src, ct);
        await changes.SampleClientIdAsync(RecordSide.Dst, dst, ct);
        changes.Current.Should().Be(0);
        clock.Advance(TimeSpan.FromSeconds(1));
        await changes.SampleClientIdAsync(RecordSide.Dst, dst, ct);
        await changes.SampleClientIdAsync(RecordSide.Src, src, ct);
        await changes.SampleClientIdAsync(RecordSide.Dst, dst, ct);

        changes.SourceCurrent.Should().Be(0);
        changes.DestinationCurrent.Should().Be(1);
        changes.Current.Should().Be(1);
    }

    [Fact]
    public async Task A_client_id_denial_preserves_the_last_id_and_connection_events_still_count()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var mux = new EventCountingMultiplexer();
        using var changes = new ConnectionChanges(mux.Multiplexer);
        var server = Substitute.For<IServer>();
        server.EndPoint.Returns(new DnsEndPoint("redis", 6379));
        var denied = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM User mover has no permissions to run the 'client|id' command");
        server.ExecuteAsync("CLIENT", "ID").Returns(_ => clock.GetUtcNow().ToUnixTimeSeconds() switch
        {
            0 => Task.FromResult(RedisResult.Create(7)),
            1 => Task.FromException<RedisResult>(denied),
            _ => Task.FromResult(RedisResult.Create(8)),
        });
        var ct = TestContext.Current.CancellationToken;

        await changes.SampleClientIdAsync(RecordSide.Src, server, ct);
        clock.Advance(TimeSpan.FromSeconds(1));
        await changes.SampleClientIdAsync(RecordSide.Src, server, ct);
        changes.Current.Should().Be(0);
        changes.Observe(RecordSide.Src);
        changes.SourceCurrent.Should().Be(1);
        clock.Advance(TimeSpan.FromSeconds(1));
        await changes.SampleClientIdAsync(RecordSide.Src, server, ct);
        changes.SourceCurrent.Should().Be(2);
        changes.DestinationCurrent.Should().Be(0);
    }
}
