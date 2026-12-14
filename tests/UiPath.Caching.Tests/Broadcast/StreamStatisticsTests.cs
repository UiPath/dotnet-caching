using StackExchange.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class StreamStatisticsTests
{
    private const string StreamName = "streams:orders";
    private const string GroupName = "group-a";
    private const string OtherGroup = "group-b";
    private const string OtherStream = "streams:other";

    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Period = TimeSpan.FromMinutes(1);

    private readonly ManualTimeProvider _clock = new(Start);

    [Fact]
    public void A_published_snapshot_is_observed_with_stream_and_group_tags_only()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        _clock.Advance(TimeSpan.FromSeconds(10));

        sut.Publish(Snapshot(length: 7, groups: [Group(GroupName, lag: 3, pending: 4, entriesRead: 5, consumerCount: 2, lastDelivered: Start, maxIdle: 1.5, consumersPending: 6)]));

        harness.Read(Metrics.StreamLength).Should().Be(7);
        harness.Read(Metrics.StreamConsumerGroupCount).Should().Be(2);
        harness.Read(Metrics.StreamRadixTreeKeys).Should().Be(8);
        harness.Read(Metrics.StreamRadixTreeNodes).Should().Be(9);
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().Be(3);
        harness.Read(Metrics.StreamGroupPendingMessageCount, GroupName).Should().Be(4);
        harness.Read(Metrics.StreamGroupEntriesRead, GroupName).Should().Be(5);
        harness.Read(Metrics.StreamGroupConsumerCount, GroupName).Should().Be(2);
        harness.Read(Metrics.StreamGroupLastDeliveredAge, GroupName).Should().Be(10);
        harness.Read(Metrics.StreamGroupConsumersMaxIdle, GroupName).Should().Be(1.5);
        harness.Read(Metrics.StreamGroupConsumersPending, GroupName).Should().Be(6);
        harness.Registrations.Where(r => r.Name.Contains("StreamGroup")).Should().OnlyContain(r => r.Tags == $"stream={StreamName},group={GroupName}");
        harness.Registrations.Where(r => !r.Name.Contains("StreamGroup")).Should().OnlyContain(r => r.Tags == $"stream={StreamName}");
        harness.Registrations.Should().HaveCount(4 + 7);
    }

    [Fact]
    public void A_snapshot_is_swapped_whole()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        var firstGroups = new List<GroupSnapshot> { Group(GroupName, lag: 1, pending: 1) };
        var first = Snapshot(length: 1, groups: firstGroups);
        sut.Publish(first);

        sut.Publish(Snapshot(length: 2, groups: [Group(OtherGroup, lag: 2, pending: 2)]));

        harness.Read(Metrics.StreamLength).Should().Be(2);
        harness.Read(Metrics.StreamGroupPendingMessageCount, OtherGroup).Should().Be(2);
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupPendingMessageCount, GroupName).Should().BeNull();
        first.Length.Should().Be(1);
        firstGroups.Should().ContainSingle().Which.Should().Be(Group(GroupName, lag: 1, pending: 1));
        harness.Registrations.Should().HaveCount(4 + 7 + 7);
    }

    [Fact]
    public void RemoveExcept_removes_only_the_streams_that_are_absent_and_disposes_their_registrations()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(stream: StreamName, groups: [Group(GroupName)]));
        sut.Publish(Snapshot(stream: OtherStream, groups: [Group(GroupName), Group(OtherGroup)]));

        sut.RemoveExcept(new HashSet<RedisKey> { (RedisKey)StreamName });

        harness.DisposedFor(OtherStream).Should().Be(4 + 7 + 7);
        harness.HandlesOf(OtherStream).Should().OnlyContain(h => h.DisposeCount == 1);
        harness.HandlesOf(StreamName).Should().HaveCount(4 + 7).And.OnlyContain(h => h.DisposeCount == 0);
        harness.Read(Metrics.StreamLength).Should().Be(1);
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().Be(1);
    }

    [Fact]
    public void After_StopPublishing_a_publish_is_ignored_and_Dispose_disposes_every_handle_once()
    {
        var harness = Observable();
        var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        sut.StopPublishing();
        sut.Publish(Snapshot(stream: OtherStream, groups: [Group(OtherGroup)]));

        harness.Handles.Should().HaveCount(4 + 7).And.OnlyContain(h => h.DisposeCount == 0);
        sut.Dispose();
        sut.Dispose();
        harness.Handles.Should().OnlyContain(h => h.DisposeCount == 1);
    }

    [Fact]
    public void After_StopPublishing_a_push_only_provider_gets_nothing()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        using var sut = new StreamStatistics(provider, _clock, Period);
        sut.StopPublishing();

        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        provider.DidNotReceiveWithAnyArgs().TrackMetric(default!, default, default);
    }

    [Fact]
    public void Consumers_that_were_not_read_are_omitted_and_a_group_read_with_no_consumers_reports_zero()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);

        sut.Publish(Snapshot(groups:
        [
            Group(GroupName, maxIdle: null, consumersPending: null),
            Group(OtherGroup, consumerCount: 0, maxIdle: 0, consumersPending: 0),
        ]));

        harness.Read(Metrics.StreamGroupConsumersMaxIdle, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupConsumersPending, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupPendingMessageCount, GroupName).Should().Be(0);
        harness.Read(Metrics.StreamGroupConsumersMaxIdle, OtherGroup).Should().Be(0);
        harness.Read(Metrics.StreamGroupConsumersPending, OtherGroup).Should().Be(0);
    }

    [Fact]
    public void Push_only_provider_gets_no_consumer_aggregates_for_a_group_whose_consumers_were_not_read()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        var tracked = new List<(string Name, string Tags)>();
        provider.When(p => p.TrackMetric(Arg.Any<string>(), Arg.Any<double>(), Arg.Any<TelemetryTags<string>>()))
            .Do(ci => tracked.Add((ci.ArgAt<string>(0), Describe(ci.ArgAt<TelemetryTags<string>>(2)))));
        using var sut = new StreamStatistics(provider, _clock, Period);

        sut.Publish(Snapshot(groups:
        [
            Group(GroupName, maxIdle: null, consumersPending: null),
            Group(OtherGroup, consumerCount: 0, maxIdle: 0, consumersPending: 0),
        ]));

        var consumerMetrics = tracked.Where(t => t.Name is Metrics.StreamGroupConsumersMaxIdle or Metrics.StreamGroupConsumersPending).ToList();
        consumerMetrics.Should().HaveCount(2).And.OnlyContain(t => t.Tags == $"stream={StreamName},group={OtherGroup}");
        tracked.Should().Contain(t => t.Name == Metrics.StreamGroupPendingMessageCount && t.Tags == $"stream={StreamName},group={GroupName}");
    }

    [Fact]
    public void Readings_go_null_once_the_lease_ends()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(length: 1, groups: [Group(GroupName)], lease: TimeSpan.FromSeconds(30)));

        _clock.Advance(TimeSpan.FromSeconds(29));
        harness.Read(Metrics.StreamLength).Should().Be(1);

        _clock.Advance(TimeSpan.FromSeconds(1));
        harness.Read(Metrics.StreamLength).Should().BeNull();
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().BeNull();
    }

    [Fact]
    public void Readings_go_null_when_the_sample_is_older_than_two_periods()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(length: 1, groups: [Group(GroupName)], lease: TimeSpan.FromHours(1)));

        _clock.Advance(Period * 2);
        harness.Read(Metrics.StreamLength).Should().Be(1);

        _clock.Advance(TimeSpan.FromTicks(1));
        harness.Read(Metrics.StreamLength).Should().BeNull();
        harness.Read(Metrics.StreamGroupPendingMessageCount, GroupName).Should().BeNull();
    }

    [Fact]
    public void A_removed_group_disposes_its_registrations()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName), Group(OtherGroup)]));

        sut.Remove((RedisKey)StreamName, GroupName);

        harness.Disposed(GroupName).Should().Be(7);
        harness.Disposed(OtherGroup).Should().Be(0);
        harness.Read(Metrics.StreamGroupLag, OtherGroup).Should().Be(1);
    }

    [Fact]
    public void A_removed_stream_disposes_its_registrations_and_those_of_its_groups()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        sut.Remove((RedisKey)StreamName);

        harness.Handles.Should().HaveCount(11).And.OnlyContain(h => h.DisposeCount == 1);
    }

    [Fact]
    public void A_group_missing_from_the_next_snapshot_is_disposed()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName), Group(OtherGroup)]));

        sut.Publish(Snapshot(groups: [Group(OtherGroup)]));

        harness.Disposed(GroupName).Should().Be(7);
        harness.Disposed(OtherGroup).Should().Be(0);
    }

    [Fact]
    public void Disposing_disposes_every_registration_once_and_readings_go_null()
    {
        var harness = Observable();
        var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        sut.Dispose();
        sut.Dispose();
        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        harness.Handles.Should().HaveCount(11).And.OnlyContain(h => h.DisposeCount == 1);
        harness.Read(Metrics.StreamLength).Should().BeNull();
    }

    [Fact]
    public void A_failing_registration_rolls_back_the_handles_already_registered_and_rethrows()
    {
        var harness = Observable(failOnRegistration: 3);
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);

        var act = () => sut.Publish(Snapshot(groups: [Group(GroupName)]));

        act.Should().Throw<InvalidOperationException>();
        harness.Handles.Should().HaveCount(2).And.OnlyContain(h => h.DisposeCount == 1);
    }

    [Fact]
    public void A_handle_that_throws_on_dispose_does_not_keep_the_others_alive()
    {
        var harness = Observable(throwOnDispose: true);
        var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName)]));

        var act = sut.Dispose;

        act.Should().NotThrow();
        harness.Handles.Should().OnlyContain(h => h.DisposeCount == 1);
    }

    [Fact]
    public void Unknown_lag_and_missing_delivery_are_omitted()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);

        sut.Publish(Snapshot(groups: [Group(GroupName, lag: null, entriesRead: null, lastDelivered: null)]));

        harness.Read(Metrics.StreamGroupLag, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupEntriesRead, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupLastDeliveredAge, GroupName).Should().BeNull();
        harness.Read(Metrics.StreamGroupPendingMessageCount, GroupName).Should().NotBeNull();
    }

    [Fact]
    public void A_future_delivery_reports_age_0()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);

        sut.Publish(Snapshot(groups: [Group(GroupName, lastDelivered: Start + TimeSpan.FromMinutes(5))]));

        harness.Read(Metrics.StreamGroupLastDeliveredAge, GroupName).Should().Be(0);
    }

    [Fact]
    public void EntriesRead_can_go_down_after_a_recreated_group()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(groups: [Group(GroupName, entriesRead: 100)]));
        harness.Read(Metrics.StreamGroupEntriesRead, GroupName).Should().Be(100);

        sut.Publish(Snapshot(groups: [Group(GroupName, entriesRead: 3)]));

        harness.Read(Metrics.StreamGroupEntriesRead, GroupName).Should().Be(3);
        harness.Registrations.Where(r => r.Name == Metrics.StreamGroupEntriesRead).Should().OnlyContain(r => r.IsGauge);
    }

    [Fact]
    public void Push_only_provider_gets_each_field_through_TrackMetric_with_bounded_tags()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        var tracked = new List<(string Name, double Value, string Tags)>();
        provider.When(p => p.TrackMetric(Arg.Any<string>(), Arg.Any<double>(), Arg.Any<TelemetryTags<string>>()))
            .Do(ci => tracked.Add((ci.ArgAt<string>(0), ci.ArgAt<double>(1), Describe(ci.ArgAt<TelemetryTags<string>>(2)))));
        using var sut = new StreamStatistics(provider, _clock, Period);

        sut.Publish(Snapshot(length: 7, groups: [Group(GroupName, lag: null, pending: 4, entriesRead: 5, consumerCount: 2, lastDelivered: null, maxIdle: 1.5, consumersPending: 6)]));

        tracked.Where(t => !t.Name.Contains("StreamGroup")).Select(t => (t.Name, t.Value, t.Tags)).Should().BeEquivalentTo(
        [
            (Metrics.StreamLength, 7d, $"stream={StreamName}"),
            (Metrics.StreamConsumerGroupCount, 2d, $"stream={StreamName}"),
            (Metrics.StreamRadixTreeKeys, 8d, $"stream={StreamName}"),
            (Metrics.StreamRadixTreeNodes, 9d, $"stream={StreamName}"),
        ]);
        var groupTags = $"stream={StreamName},group={GroupName}";
        tracked.Where(t => t.Name.Contains("StreamGroup")).Select(t => (t.Name, t.Value, t.Tags)).Should().BeEquivalentTo(
        [
            (Metrics.StreamGroupPendingMessageCount, 4d, groupTags),
            (Metrics.StreamGroupEntriesRead, 5d, groupTags),
            (Metrics.StreamGroupConsumerCount, 2d, groupTags),
            (Metrics.StreamGroupConsumersMaxIdle, 1.5, groupTags),
            (Metrics.StreamGroupConsumersPending, 6d, groupTags),
        ]);
    }

    [Fact]
    public void Push_only_provider_that_throws_does_not_stop_the_remaining_fields()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        provider.When(p => p.TrackMetric(Metrics.StreamLength, Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Throw(new InvalidOperationException("boom"));
        using var sut = new StreamStatistics(provider, _clock, Period);

        var act = () => sut.Publish(Snapshot(groups: [Group(GroupName)]));

        act.Should().NotThrow();
        provider.Received().TrackMetric(Metrics.StreamRadixTreeNodes, 9, Arg.Any<TelemetryTags<string>>());
    }

    [Fact]
    public void EndLease_stops_every_reading_and_a_later_publish_reopens_them()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(length: 1, groups: [Group(GroupName)]));

        sut.EndLease();

        harness.Read(Metrics.StreamLength).Should().BeNull();
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().BeNull();
        sut.Publish(Snapshot(length: 5, groups: [Group(GroupName)]));
        harness.Read(Metrics.StreamLength).Should().Be(5);
        harness.Read(Metrics.StreamGroupLag, GroupName).Should().Be(1);
    }

    [Fact]
    public void A_push_only_provider_gets_nothing_from_a_snapshot_whose_lease_has_ended()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        using var sut = new StreamStatistics(provider, _clock, Period);
        var snapshot = Snapshot(groups: [Group(GroupName)], lease: TimeSpan.FromSeconds(30));
        _clock.Advance(TimeSpan.FromSeconds(30));

        sut.Publish(snapshot);

        provider.DidNotReceiveWithAnyArgs().TrackMetric(default!, default, default);
    }

    [Fact]
    public void A_push_only_provider_gets_a_snapshot_whose_lease_is_still_live()
    {
        var provider = Substitute.For<ICachingTelemetryProvider>();
        using var sut = new StreamStatistics(provider, _clock, Period);
        var snapshot = Snapshot(groups: [Group(GroupName)], lease: TimeSpan.FromSeconds(30));
        _clock.Advance(TimeSpan.FromSeconds(29));

        sut.Publish(snapshot);

        provider.Received().TrackMetric(Metrics.StreamLength, 1, Arg.Any<TelemetryTags<string>>());
    }

    [Fact]
    public void A_backward_wall_clock_step_does_not_extend_the_lease()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(length: 1, groups: [Group(GroupName)], lease: TimeSpan.FromSeconds(30)));

        _clock.Advance(TimeSpan.FromSeconds(30));
        _clock.JumpWall(-TimeSpan.FromHours(1));

        harness.Read(Metrics.StreamLength).Should().BeNull();
    }

    [Fact]
    public void A_forward_wall_clock_step_does_not_end_the_lease_early()
    {
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        sut.Publish(Snapshot(length: 1, groups: [Group(GroupName)], lease: TimeSpan.FromSeconds(30)));

        _clock.JumpWall(TimeSpan.FromHours(1));

        harness.Read(Metrics.StreamLength).Should().Be(1);
    }

    [Fact]
    public void Each_of_many_groups_reads_its_own_values()
    {
        const int GroupCount = 50;
        var harness = Observable();
        using var sut = new StreamStatistics(harness.Provider, _clock, Period);
        var groups = Enumerable.Range(0, GroupCount).Select(i => Group($"group-{i}", lag: i, pending: i * 2)).ToList();

        sut.Publish(Snapshot(groups: groups));
        sut.Publish(Snapshot(groups: [.. groups.Skip(1)]));

        harness.Read(Metrics.StreamGroupLag, "group-0").Should().BeNull();
        for (var i = 1; i < GroupCount; i++)
        {
            harness.Read(Metrics.StreamGroupLag, $"group-{i}").Should().Be(i);
            harness.Read(Metrics.StreamGroupPendingMessageCount, $"group-{i}").Should().Be(i * 2);
        }
    }

    private static string Describe(TelemetryTags<string> tags) => string.Join(",", tags.Select(t => $"{t.Key}={t.Value}"));

    private static GroupSnapshot Group(
        string name,
        long? lag = 1,
        long pending = 0,
        long? entriesRead = 0,
        long consumerCount = 1,
        DateTimeOffset? lastDelivered = null,
        double? maxIdle = 0,
        long? consumersPending = 0) =>
        new(name, lag, pending, entriesRead, consumerCount, lastDelivered, maxIdle, consumersPending);

    private static Harness Observable(int failOnRegistration = 0, bool throwOnDispose = false) => new(failOnRegistration, throwOnDispose);

    private StreamSnapshot Snapshot(long length = 1, IReadOnlyList<GroupSnapshot>? groups = null, TimeSpan? lease = null, string stream = StreamName)
    {
        var sampledAt = _clock.GetTimestamp();
        return new((RedisKey)stream, length, 2, 8, 9, groups ?? [], sampledAt, sampledAt + ((lease ?? TimeSpan.FromHours(1)).Ticks * _clock.TimestampFrequency / TimeSpan.TicksPerSecond));
    }

    private sealed class Harness
    {
        private readonly Dictionary<string, Func<double?>> _readers = [];
        private readonly int _failOn;
        private readonly bool _throwOnDispose;
        private int _registered;

        public Harness(int failOnRegistration, bool throwOnDispose)
        {
            _failOn = failOnRegistration;
            _throwOnDispose = throwOnDispose;
            var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
            var instruments = (IObservableTelemetryProvider)observable;
            instruments.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
                .Returns(ci => Register(ci.ArgAt<string>(0), ci.ArgAt<Func<double?>>(1), ci.ArgAt<TelemetryTags<string>>(2), isGauge: true));
            instruments.RegisterObservableCounter(Arg.Any<string>(), Arg.Any<Func<long?>>(), Arg.Any<TelemetryTags<string>>())
                .Returns(ci =>
                {
                    var read = ci.ArgAt<Func<long?>>(1);
                    return Register(ci.ArgAt<string>(0), () => read(), ci.ArgAt<TelemetryTags<string>>(2), isGauge: false);
                });
            Provider = observable;
        }

        public ICachingTelemetryProvider Provider { get; }

        public List<Handle> Handles { get; } = [];

        public IEnumerable<Handle> Registrations => Handles;

        public double? Read(string name, string? group = null, string stream = StreamName) => _readers[Key(name, group, stream)]();

        public int Disposed(string group) => Handles.Count(h => h.Tags.EndsWith($"group={group}", StringComparison.Ordinal) && h.DisposeCount > 0);

        public IEnumerable<Handle> HandlesOf(string stream) => Handles.Where(h => h.Tags.StartsWith($"stream={stream}", StringComparison.Ordinal));

        public int DisposedFor(string stream) => HandlesOf(stream).Count(h => h.DisposeCount > 0);

        private static string Key(string name, string? group, string stream) => group is null ? $"{stream}|{name}" : $"{stream}|{name}|{group}";

        private Handle Register(string name, Func<double?> read, TelemetryTags<string> tags, bool isGauge)
        {
            if (++_registered == _failOn)
            {
                throw new InvalidOperationException("boom");
            }
            var description = Describe(tags);
            var group = tags.FirstOrDefault(t => t.Key == "group").Value;
            var stream = tags.First(t => t.Key == "stream").Value;
            _readers[Key(name, group, stream)] = read;
            var handle = new Handle(name, description, isGauge, _throwOnDispose);
            Handles.Add(handle);
            return handle;
        }
    }

    private sealed class Handle(string name, string tags, bool isGauge, bool throwOnDispose) : IDisposable
    {
        public string Name { get; } = name;

        public string Tags { get; } = tags;

        public bool IsGauge { get; } = isGauge;

        public int DisposeCount { get; private set; }

        public void Dispose()
        {
            DisposeCount++;
            if (throwOnDispose)
            {
                throw new InvalidOperationException("boom");
            }
        }
    }
}
