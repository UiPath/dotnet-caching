using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader feeds the stability of each side's view on every pass, so the gate, which runs only when an inventory pass reaches it,
// finds the time the view has really been stable and not the time since its own first run.
public sealed partial class InstanceMoveGateTests
{
    private static readonly TimeSpan LeaderPass = TimeSpan.FromSeconds(2);

    [Fact]
    public async Task A_gate_that_runs_at_once_refuses_with_the_time_the_view_has_been_stable_over_the_window_on_each_side()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) });

        await rig.LeaderAsync(TimeSpan.Zero);

        (await rig.StartAsync()).Select(failure => failure.ToString()).Should().Equal("start.node_list:view_changed:src:stable=0s/240s", "start.node_list:view_changed:dst:stable=0s/240s");
        await rig.LeaderAsync(TimeSpan.FromSeconds(100));
        (await rig.StartAsync()).Should().OnlyContain(failure => failure.Gate == KeyMoveGateIds.StartNodeList && failure.Reason.EndsWith(":stable=100s/240s", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(null, 240)]
    [InlineData(5, 5)]
    public async Task A_gate_first_reached_late_passes_once_the_leader_has_seen_the_view_stable_for_the_window(int? configured, int window)
    {
        var options = new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120), NodeListStableWindow = configured is { } seconds ? TimeSpan.FromSeconds(seconds) : null };
        var rig = ViewRig(options);

        // The leader saw the view at once, and the first inventory pass that reaches the gate comes a second short of the window later.
        await rig.LeaderAsync(TimeSpan.FromSeconds(window - 1));
        var early = await rig.StartAsync();
        await rig.LeaderAsync(TimeSpan.FromSeconds(1));
        var due = await rig.StartAsync();

        early.Select(failure => failure.Reason).Should().Equal($"view_changed:src:stable={window - 1}s/{window}s", $"view_changed:dst:stable={window - 1}s/{window}s");
        due.Should().BeEmpty("the window has run since the leader first saw the view, not since the gate first ran");
    }

    [Theory]
    [InlineData("joined")]
    [InlineData("lapsed")]
    public async Task A_membership_or_freshness_change_on_both_sides_starts_the_window_over(string change)
    {
        var fleet = Fleet();
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) }, () => fleet);

        await rig.LeaderAsync(TimeSpan.FromSeconds(100));
        fleet = change == "joined" ? [.. fleet, fleet[0] with { Node = "other" }] : [fleet[0] with { Age = TimeSpan.FromSeconds(121) }];
        await rig.LeaderAsync(LeaderPass);
        fleet = Fleet();
        await rig.LeaderAsync(TimeSpan.FromSeconds(137));
        var refused = await rig.StartAsync();
        await rig.LeaderAsync(TimeSpan.FromSeconds(103));
        var due = await rig.StartAsync();

        refused.Select(failure => failure.Reason).Should().Equal("view_changed:src:stable=137s/240s", "view_changed:dst:stable=137s/240s");
        due.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_source_node_list_that_cannot_be_read_starts_only_the_source_window_over(bool refused)
    {
        var failing = false;
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) }, source: () => failing ? throw Failure() : Fleet());
        Exception Failure() => refused ? new RedisCommandException("the node list read is refused") : new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the node list is down");

        await rig.LeaderAsync(TimeSpan.FromSeconds(100));
        failing = true;
        await rig.LeaderAsync(LeaderPass);
        failing = false;
        await rig.LeaderAsync(TimeSpan.FromSeconds(137));

        (await rig.StartAsync()).Select(failure => failure.Reason).Should().Equal("view_changed:src:stable=137s/240s", "view_changed:dst:stable=239s/240s");
    }

    [Fact]
    public async Task A_failed_gate_read_of_one_side_starts_that_window_over()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) });

        await rig.LeaderAsync(TimeSpan.FromSeconds(239));
        rig.Views.Forgetter(RecordSide.Dst)(Group);
        await rig.LeaderAsync(TimeSpan.FromSeconds(1));

        (await rig.StartAsync()).Select(failure => failure.Reason).Should().Equal("view_changed:dst:stable=1s/240s");
    }

    [Fact]
    public async Task An_advert_that_expired_and_renewed_between_two_samples_starts_the_window_over_though_both_look_fresh()
    {
        var age = TimeSpan.Zero;
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) }, () => [.. Fleet().Select(advert => advert with { Age = age })]);

        await rig.LeaderAsync(TimeSpan.FromSeconds(100));
        age = TimeSpan.FromSeconds(119);
        await rig.LeaderAsync(TimeSpan.Zero);
        rig.Advance(TimeSpan.FromSeconds(2));
        age = TimeSpan.FromMilliseconds(500);
        await rig.LeaderAsync(TimeSpan.FromSeconds(138));

        (await rig.StartAsync()).Select(failure => failure.Reason).Should().Equal("view_changed:src:stable=138s/240s", "view_changed:dst:stable=138s/240s");
    }

    [Fact]
    public async Task A_source_view_that_holds_other_nodes_than_the_destination_says_so_and_not_that_it_keeps_changing()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) }, source: () => [.. Fleet(), Fleet()[0] with { Node = "other" }]);

        await rig.LeaderAsync(TimeSpan.FromSeconds(300));

        var reasons = (await rig.StartAsync()).Select(failure => failure.Reason).ToArray();
        reasons.Should().Contain("view_changed:src:differs_from_dst");
        reasons.Should().NotContain(reason => reason.Contains("stable=", StringComparison.Ordinal), "both sides have been stable, and the one that differs is not counted by time");
    }

    [Theory]
    [InlineData("start")]
    [InlineData("copy")]
    [InlineData("close")]
    public async Task Every_gate_that_waits_for_a_stable_view_names_its_wait_the_same_whatever_the_time(string gate)
    {
        var (input, run) = TimedCase(gate, other: false);

        var reasons = (await run(input)).Where(failure => failure.Reason.Contains("view_changed", StringComparison.Ordinal)).ToArray();

        reasons.Should().HaveCount(2);
        reasons.Should().OnlyContain(failure => StartGates.IsTimed(failure.ToString()));
        reasons.Select(failure => StartGates.WithoutTiming(failure.ToString())).Should().OnlyHaveUniqueItems()
            .And.OnlyContain(name => !name.Any(char.IsDigit) && name.EndsWith("view_changed", StringComparison.Ordinal) || name.Contains("view_changed:", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("start", "start.node_list:view_changed:src:differs_from_dst")]
    [InlineData("copy", "instance.drain_readiness:src:view_changed:differs_from_dst")]
    [InlineData("close", "close.node_readiness:src:view_changed:differs_from_dst")]
    public async Task A_source_that_shows_other_nodes_than_the_destination_says_so_at_every_gate_that_waits_for_a_stable_view(string gate, string expected)
    {
        var (input, run) = TimedCase(gate, other: true);

        var reasons = (await run(input)).Select(failure => failure.ToString()).ToArray();

        reasons.Should().Contain(expected);
        reasons.Should().NotContain(reason => reason.Contains("src:view_changed:stable", StringComparison.Ordinal) || reason.Contains("view_changed:src:stable", StringComparison.Ordinal));
    }
    [Fact]
    public async Task A_leader_that_forgets_the_views_starts_both_windows_over()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) });

        await rig.LeaderAsync(TimeSpan.FromSeconds(300));
        rig.Views.Forget(Group);
        await rig.LeaderAsync(TimeSpan.FromSeconds(10));

        (await rig.StartAsync()).Select(failure => failure.Reason).Should().Equal("view_changed:src:stable=10s/240s", "view_changed:dst:stable=10s/240s");
    }

    [Fact]
    public async Task A_source_read_that_another_caller_cancelled_starts_the_window_over_and_does_not_fail_the_pass()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) });
        await rig.LeaderAsync(TimeSpan.FromSeconds(300));

        // The read is shared with a caller whose token ended it, while this pass's own token is live.
        await rig.Views.ObserveSourceAsync(Group, new CancelledSource(), Ct);

        rig.Views.Observer(RecordSide.Src)(Group, Fleet()).Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public async Task A_source_read_that_the_pass_itself_cancelled_is_not_swallowed()
    {
        var rig = ViewRig(new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(120) });
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var observe = () => rig.Views.ObserveSourceAsync(Group, new CancelledSource(), cancelled.Token);

        await observe.Should().ThrowAsync<OperationCanceledException>();
    }

    private static NodeAdvert[] Fleet() => [.. Ready().Start.Advertised];

    // The views of both sides have been stable for five seconds, short of the window; with other, the source shows one node more than the destination.
    private static (InstanceMoveGateInput Input, Func<InstanceMoveGateInput, Task<IReadOnlyList<GateFailure>>> Run) TimedCase(string gate, bool other)
    {
        var (input, target) = gate switch
        {
            "copy" => CopyCase(),
            "close" => CloseCase(),
            _ => (Ready(), null!),
        };
        var seen = input.Start.Advertised;
        var elsewhere = other ? [.. seen, seen[0] with { Node = "other" }] : seen;
        InstanceSideView View(IReadOnlyList<NodeAdvert> adverts) => new(input.Start.State, adverts, TimeSpan.FromSeconds(5));
        input = input with
        {
            Source = input.Source with { ReadView = (_, _) => Task.FromResult(View(elsewhere)) },
            Destination = input.Destination with { ReadView = (_, _) => Task.FromResult(View(seen)) },
        };
        Func<InstanceMoveGateInput, Task<IReadOnlyList<GateFailure>>> run = gate switch
        {
            "copy" => async given => (await InstanceMoveGates.BeforeCopyAsync(given, PlannerKit.Defaults, Ct, target)).Failures,
            "close" => async given => (await InstanceMoveGates.BeforeCloseAsync(given, CloseOptions, target, Ct)).Failures,
            _ => async given => (await InstanceMoveGates.BeforeStartAsync(given, PlannerKit.Defaults, Ct)).Failures,
        };
        return (input, run);
    }

    private static ViewRigKit ViewRig(StageDriverOptions options, Func<IReadOnlyList<NodeAdvert>>? destination = null, Func<IReadOnlyList<NodeAdvert>>? source = null)
    {
        var ready = Ready();
        var time = (ManualTimeProvider)ready.Time;
        var views = new SideViewStability(time, options.AdvertFresh);
        destination ??= Fleet;

        // The gate's side views read their own adverts and observe them the way the gate inputs wire them.
        InstanceMoveGateSide Wire(InstanceMoveGateSide side, RecordSide role, Func<IReadOnlyList<NodeAdvert>> read)
        {
            var observe = views.Observer(role);
            return side with
            {
                ReadView = (group, _) =>
                {
                    var fleet = read();
                    return Task.FromResult(new InstanceSideView(ready.Start.State, fleet, observe(group, fleet)));
                },
            };
        }

        var input = WithViews(ready with { Source = Wire(ready.Source, RecordSide.Src, source ?? destination), Destination = Wire(ready.Destination, RecordSide.Dst, destination) });
        return new ViewRigKit(input, views, options, time, destination, source ?? destination);
    }

    private sealed class ViewRigKit(InstanceMoveGateInput input, SideViewStability views, StageDriverOptions options, ManualTimeProvider time, Func<IReadOnlyList<NodeAdvert>> destination, Func<IReadOnlyList<NodeAdvert>> source)
    {
        public SideViewStability Views => views;

        public DateTimeOffset Now => time.GetUtcNow();

        public void Advance(TimeSpan span) => time.Advance(span);

        // Leader passes every two seconds, the last one shorter, as the driver's loop runs whether or not a gate is reached.
        public async Task LeaderAsync(TimeSpan span)
        {
            var sourceAdverts = new FleetSource(source);
            var end = time.GetUtcNow() + span;
            while (true)
            {
                views.ObserveDestination(Group, destination());
                await views.ObserveSourceAsync(Group, sourceAdverts, Ct);
                var left = end - time.GetUtcNow();
                if (left <= TimeSpan.Zero)
                {
                    return;
                }

                time.Advance(left < LeaderPass ? left : LeaderPass);
            }
        }

        public async Task<IReadOnlyList<GateFailure>> StartAsync() =>
            (await InstanceMoveGates.BeforeStartAsync(input, options, Ct)).Failures;
    }

    private sealed class CancelledSource : IAdvertSource
    {
        public Task<IReadOnlyList<NodeAdvert>> ReadAsync(CancellationToken cancellationToken) => Task.FromCanceled<IReadOnlyList<NodeAdvert>>(new CancellationToken(true));
    }

    private sealed class FleetSource(Func<IReadOnlyList<NodeAdvert>> read) : IAdvertSource
    {
        public Task<IReadOnlyList<NodeAdvert>> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(read());
    }
}
