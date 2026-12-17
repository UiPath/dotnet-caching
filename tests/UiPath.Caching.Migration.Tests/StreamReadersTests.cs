using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class StreamReadersTests
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan MaxViewAge = TimeSpan.FromMinutes(2);

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly FakeStreamGroups _groups = new();
    private readonly FormatNegotiationOptions _negotiation = new() { LivenessWindow = TimeSpan.FromSeconds(120), AdvertiseInterval = Interval, MaxViewAge = MaxViewAge };
    private readonly List<string> _ignored = [];
    private int _scans;
    private IReadOnlyList<StreamKey> _streams = [Shared("s1")];
    private Exception? _scanFailure;
    private TimeSpan _scanTakes;
    private Task<IReadOnlyList<StreamKey>>? _scan;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_group_whose_consumer_read_within_the_liveness_window_is_a_reader()
    {
        _groups.Add("s1", "urn:orders-abc", TimeSpan.FromMilliseconds(300));
        _groups.Add("s1", "urn:edge", TimeSpan.FromSeconds(120));

        (await Readers().ReadAsync(Ct)).Groups.Should().BeEquivalentTo("urn:orders-abc", "urn:edge");
    }

    [Fact]
    public async Task A_group_no_consumer_ever_read_or_one_idle_past_the_liveness_window_is_ignored()
    {
        _groups.Add("s1", "urn:never-read", null);
        _groups.Add("s1", "urn:gone", TimeSpan.FromSeconds(121));
        _groups.Add("s1", "urn:alive", TimeSpan.FromSeconds(1));

        (await Readers().ReadAsync(Ct)).Groups.Should().Equal("urn:alive");
    }

    [Fact]
    public async Task A_group_of_the_routers_own_stacks_is_ignored_and_one_of_a_named_stack_of_the_application_is_a_reader()
    {
        _groups.Add("s1", "urn:host-p123?stack=uipath.caching.migration", TimeSpan.Zero);
        _groups.Add("s1", "urn:host-p124?stack=UiPath.Caching.Migration.Source", TimeSpan.Zero);
        _groups.Add("s1", "urn:old-host?stack=reports", TimeSpan.Zero);
        _groups.Add("s1", "urn:old-host?stack=uipath.caching.migration.other", TimeSpan.Zero);
        _groups.Add("s1", "urn:host", TimeSpan.Zero);

        (await Readers().ReadAsync(Ct)).Groups.Should().Equal("urn:host", "urn:old-host?stack=reports", "urn:old-host?stack=uipath.caching.migration.other");
    }

    [Theory]
    [InlineData("urn:host?stack=reports", "urn:host?stack=")]
    [InlineData("urn:host?STACK=reports", "urn:host?STACK=")]
    [InlineData("urn:host", "")]
    [InlineData("urn:host?zone=1", "")]
    public void The_stacks_of_a_group_are_its_name_up_to_the_end_of_the_stack_marker(string group, string stacks) =>
        StreamReaders.StacksOf(group).ToString().Should().Be(stacks);

    [Theory]
    [InlineData("urn:host", "urn:host?stack=")]
    [InlineData("urn:host?zone=1", "urn:host?stack=")]
    public void The_stacks_of_a_node_start_with_its_identity_without_the_query_as_a_named_stack_forms_its_own(string identity, string stacks) =>
        StreamReaders.StacksOfNode(identity).Should().Be(stacks);

    [Fact]
    public async Task A_group_that_a_live_router_entry_accounts_for_costs_no_lookup_and_counts_as_read_when_it_is_listed()
    {
        _groups.Add("s1", "urn:host", TimeSpan.FromSeconds(50));
        _groups.Add("s1", "urn:host?stack=reports", null);
        _groups.Add("s1", "urn:old-build", TimeSpan.FromSeconds(3));
        var readers = Readers();
        readers.Account([], [with(StringComparer.OrdinalIgnoreCase), "URN:Host", "urn:host?stack="]);

        var view = await readers.ReadAsync(Ct);

        _groups.Lookups.Should().Be(1, "only the group no router entry accounts for is looked up");
        view.SinceRead.Should().Equal(new Dictionary<string, TimeSpan>
        {
            ["urn:host"] = TimeSpan.Zero,
            ["urn:host?stack=reports"] = TimeSpan.Zero,
            ["urn:old-build"] = TimeSpan.FromSeconds(3),
        });
    }

    [Fact]
    public async Task A_group_on_the_ignore_list_is_ignored_whatever_its_case()
    {
        _groups.Add("s1", "urn:old-build", TimeSpan.Zero);
        _groups.Add("s1", "urn:other", TimeSpan.Zero);
        _ignored.Add("URN:Old-Build");

        (await Readers().ReadAsync(Ct)).Groups.Should().Equal("urn:other");
    }

    [Fact]
    public async Task The_keys_are_listed_again_only_after_their_lifetime_and_the_view_carries_when_its_groups_were_read()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();

        var first = await readers.ReadAsync(Ct);
        _clock.Advance(Interval);
        var second = await readers.ReadAsync(Ct);

        _groups.GroupReads.Should().Be(2);
        _scans.Should().Be(1, "the keys are kept for a few minutes");
        _clock.GetElapsedTime(first.GroupsAt, second.GroupsAt).Should().Be(Interval);
        readers.View.Should().BeSameAs(second);

        _clock.Advance(readers.KeyLifetime);
        await readers.ReadAsync(Ct);
        _scans.Should().Be(2);
    }

    [Fact]
    public async Task The_view_carries_when_the_listing_of_its_stream_keys_began_for_as_long_as_the_keys_are_kept()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        _scanTakes = TimeSpan.FromSeconds(100);
        var readers = Readers();

        var first = await readers.ReadAsync(Ct);
        _clock.Advance(Interval);
        var second = await readers.ReadAsync(Ct);

        _clock.GetElapsedTime(first.KeysAt, first.GroupsAt).Should().Be(TimeSpan.FromSeconds(100), "the keys are as old as the start of their listing");
        second.KeysAt.Should().Be(first.KeysAt);
        _scans.Should().Be(1);
    }

    [Fact]
    public async Task A_listing_that_was_asked_for_lists_the_keys_again_whatever_their_lifetime_and_says_which_request_it_answers()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        (await readers.ReadAsync(Ct)).KeysRequest.Should().Be(0);

        var request = readers.ListKeys();
        _streams = [Shared("s1"), Shared("s2")];
        _groups.Add("s2", "urn:old-build", TimeSpan.Zero);
        var view = await readers.ReadAsync(Ct);

        _scans.Should().Be(2, "a stream an older node created since the last listing is not in it");
        view.KeysRequest.Should().Be(request);
        view.Groups.Should().Equal("urn:a", "urn:old-build");

        (await readers.ReadAsync(Ct)).KeysRequest.Should().Be(request);
        _scans.Should().Be(2, "a request is answered once");
    }

    [Fact]
    public async Task A_listing_that_was_asked_for_and_failed_is_still_owed()
    {
        var readers = Readers();
        await readers.ReadAsync(Ct);
        var request = readers.ListKeys();
        _scanFailure = new InvalidOperationException("A primary is not connected");
        var failed = () => readers.ReadAsync(Ct);
        await failed.Should().ThrowAsync<InvalidOperationException>();
        readers.View!.KeysRequest.Should().Be(0);

        _scanFailure = null;
        (await readers.ReadAsync(Ct)).KeysRequest.Should().Be(request);
    }

    [Fact]
    public async Task A_listing_that_was_asked_for_and_failed_on_the_groups_lists_the_keys_again_before_it_answers()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        await readers.ReadAsync(Ct);
        var request = readers.ListKeys();
        _groups.Failure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
        var failed = () => readers.ReadAsync(Ct);
        await failed.Should().ThrowAsync<RedisConnectionException>();
        readers.View!.KeysRequest.Should().Be(0);

        // A stream an older node creates between the two attempts.
        _streams = [Shared("s1"), Shared("s2")];
        _groups.Add("s2", "urn:old-build", TimeSpan.Zero);
        _groups.Failure = null;
        var view = await readers.ReadAsync(Ct);

        _scans.Should().Be(3, "the keys of the failed attempt answer no request");
        view.KeysRequest.Should().Be(request);
        view.Groups.Should().Equal("urn:a", "urn:old-build");
    }

    [Fact]
    public async Task A_stream_created_after_the_listing_for_a_switch_is_listed_within_the_shortest_upgrade_hold()
    {
        var hold = _negotiation.LivenessWindow + (2 * Interval);
        _negotiation.UpgradeHold = hold;
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        readers.ListKeys();
        var switched = await readers.ReadAsync(Ct);

        _streams = [Shared("s1"), Shared("s2")];
        _groups.Add("s2", "urn:old-build", TimeSpan.Zero);
        var view = switched;
        while (_clock.GetElapsedTime(switched.GroupsAt) + Interval < hold)
        {
            _clock.Advance(Interval);
            view = await readers.ReadAsync(Ct);
        }

        readers.KeyLifetime.Should().Be(hold / 2);
        view.Groups.Should().Equal(["urn:a", "urn:old-build"], "a hold that began with the switch has not ended yet");
    }

    [Fact]
    public void The_keys_are_never_used_longer_than_five_minutes_and_an_empty_list_no_longer_than_the_keys()
    {
        _negotiation.UpgradeHold = TimeSpan.FromHours(1);
        Readers().KeyLifetime.Should().Be(StreamReaders.MaxKeyLifetime);
        Readers().EmptyKeyLifetime.Should().Be(StreamReaders.MaxEmptyKeyLifetime);

        _negotiation.UpgradeHold = TimeSpan.FromSeconds(60);
        Readers().EmptyKeyLifetime.Should().Be(TimeSpan.FromSeconds(30));
        Readers().MaxKeyAge.Should().Be(TimeSpan.FromSeconds(60), "keys as old as the hold stand for nothing");
    }

    [Fact]
    public async Task A_read_is_placed_from_the_time_its_lookup_answered_however_long_the_listing_took_to_reach_it()
    {
        _groups.Add("s1", "urn:slow", TimeSpan.FromSeconds(1));
        _groups.Add("s1", "urn:restarted", TimeSpan.FromSeconds(5));
        _groups.Lookup = group =>
        {
            if (group == "urn:slow")
            {
                _clock.Advance(TimeSpan.FromSeconds(15));
            }
        };

        var view = await Readers().ReadAsync(Ct);

        // The read was 5 s before its lookup answered, which is 10 s after the listing began.
        view.SinceRead["urn:restarted"].Should().Be(TimeSpan.FromSeconds(-10));
        view.SinceRead["urn:slow"].Should().Be(TimeSpan.FromSeconds(-14));
        _clock.GetElapsedTime(view.GroupsAt).Should().Be(TimeSpan.FromSeconds(15));
    }

    [Fact]
    public async Task The_view_carries_the_latest_read_of_a_group_on_any_of_its_streams()
    {
        _streams = [Shared("s1"), Shared("s2")];
        _groups.Add("s1", "urn:a", TimeSpan.FromSeconds(50));
        _groups.Add("s2", "urn:a", TimeSpan.FromSeconds(5));
        _groups.Add("s1", "urn:b", TimeSpan.FromSeconds(7));
        _groups.Add("s2", "urn:b", TimeSpan.FromSeconds(121));

        var view = await Readers().ReadAsync(Ct);

        view.Groups.Should().Equal("urn:a", "urn:b");
        view.SinceRead.Should().Equal(new Dictionary<string, TimeSpan> { ["urn:a"] = TimeSpan.FromSeconds(5), ["urn:b"] = TimeSpan.FromSeconds(7) });
    }

    [Fact]
    public async Task The_view_tells_the_groups_that_read_a_stream_of_the_applications_own_with_their_last_read_on_one()
    {
        _streams = [Own("s1"), Shared("custom")];
        _groups.Add("s1", "urn:old-build", TimeSpan.FromSeconds(5));
        _groups.Add("custom", "urn:other-app", TimeSpan.FromSeconds(3));
        _groups.Add("s1", "urn:both", TimeSpan.FromSeconds(50));
        _groups.Add("custom", "urn:both", TimeSpan.FromSeconds(5));

        var view = await Readers().ReadAsync(Ct);

        view.SinceRead.Should().Equal(new Dictionary<string, TimeSpan>
        {
            ["urn:both"] = TimeSpan.FromSeconds(5),
            ["urn:old-build"] = TimeSpan.FromSeconds(5),
            ["urn:other-app"] = TimeSpan.FromSeconds(3),
        });
        view.SinceOwnRead.Should().Equal(
            new Dictionary<string, TimeSpan> { ["urn:both"] = TimeSpan.FromSeconds(50), ["urn:old-build"] = TimeSpan.FromSeconds(5) },
            "a stream that may be anyone's takes nothing from the streams that are the application's own");
    }

    [Fact]
    public async Task On_a_stream_of_the_applications_own_only_an_identity_of_the_application_spares_a_lookup()
    {
        _streams = [Own("s1"), Shared("custom")];
        _groups.Add("s1", "urn:shared-host", null);
        _groups.Add("custom", "urn:shared-host", null);
        var readers = Readers();
        readers.Account([], [with(StringComparer.OrdinalIgnoreCase), "urn:shared-host"]);

        var view = await readers.ReadAsync(Ct);

        _groups.Lookups.Should().Be(1, "another application's entry accounts for no group on the application's own stream, so the group is looked up there");
        view.SinceRead.Keys.Should().Equal("urn:shared-host");
        view.SinceOwnRead.Should().BeEmpty("no consumer ever read the group on the application's own stream");
    }

    [Fact]
    public async Task Changed_is_raised_by_the_first_listing_by_one_that_changes_the_groups_and_by_one_that_was_asked_for()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        var changes = 0;
        readers.Changed += () => changes++;

        await readers.ReadAsync(Ct);
        changes.Should().Be(1);
        await readers.ReadAsync(Ct);
        changes.Should().Be(1, "the same groups wake no pass");

        _groups.Add("s1", "urn:b", TimeSpan.Zero);
        await readers.ReadAsync(Ct);
        changes.Should().Be(2);

        readers.ListKeys();
        await readers.ReadAsync(Ct);
        changes.Should().Be(3, "the pass that waits for the keys is woken");
    }

    [Fact]
    public async Task A_list_that_found_no_stream_is_listed_again_after_a_minute_so_a_stream_created_later_is_seen()
    {
        _streams = [];
        var readers = Readers();
        (await readers.ReadAsync(Ct)).Groups.Should().BeEmpty();

        _streams = [Shared("s1")];
        _groups.Add("s1", "urn:old-build", TimeSpan.Zero);
        _clock.Advance(readers.EmptyKeyLifetime);

        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:old-build");
        _scans.Should().Be(2);
    }

    [Fact]
    public async Task A_failed_read_throws_and_leaves_the_last_view_so_the_gate_can_tell_its_age()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        var view = await readers.ReadAsync(Ct);
        _groups.Failure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
        _clock.Advance(Interval);

        var failed = () => readers.ReadAsync(Ct);
        await failed.Should().ThrowAsync<RedisConnectionException>();
        readers.View.Should().BeSameAs(view);

        _groups.Failure = null;
        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:a");
    }

    [Fact]
    public async Task A_failed_scan_throws_and_the_keys_are_scanned_again()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        _scanFailure = new InvalidOperationException("A primary is not connected");

        var failed = () => readers.ReadAsync(Ct);
        await failed.Should().ThrowAsync<InvalidOperationException>();
        readers.View.Should().BeNull();

        _scanFailure = null;
        (await readers.ReadAsync(Ct)).Groups.Should().Equal("urn:a");
        _scans.Should().Be(2);
    }

    [Fact]
    public async Task A_listing_that_takes_longer_than_the_view_may_age_is_given_up_and_leaves_no_view()
    {
        var hanging = new TaskCompletionSource<IReadOnlyList<StreamKey>>(TaskCreationOptions.RunContinuationsAsynchronously);
        _scan = hanging.Task;
        var readers = Readers();

        var listing = readers.ReadAsync(Ct);
        _clock.Advance(MaxViewAge - TimeSpan.FromSeconds(1));
        listing.IsCompleted.Should().BeFalse();
        _clock.Advance(TimeSpan.FromSeconds(1));

        // Bounded, so a listing that is never given up fails the test and does not hang it.
        var late = () => listing.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        await late.Should().ThrowAsync<TimeoutException>().WithMessage("*could not be listed within*");
        readers.View.Should().BeNull();
    }

    [Fact]
    public async Task The_loop_lists_at_once_then_every_interval_and_sooner_when_the_keys_are_asked_for()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        var readers = Readers();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var loop = readers.RunAsync(stop.Token);
        await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(readers.PollInterval));
        _groups.GroupReads.Should().Be(1, "the first listing does not wait");

        await TickAsync(readers, TimeSpan.FromSeconds(14));
        _groups.GroupReads.Should().Be(1);
        await TickAsync(readers, TimeSpan.FromSeconds(1));
        _groups.GroupReads.Should().Be(2);

        readers.ListKeys();
        await TickAsync(readers, TimeSpan.FromSeconds(1));
        _groups.GroupReads.Should().Be(3);
        _scans.Should().Be(2);

        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task The_loop_survives_a_failed_listing_and_tries_again_after_its_backoff()
    {
        _groups.Add("s1", "urn:a", TimeSpan.Zero);
        _scanFailure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
        var readers = Readers();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var loop = readers.RunAsync(stop.Token);
        await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(readers.PollInterval));
        _scans.Should().Be(1);
        readers.View.Should().BeNull();

        _scanFailure = null;
        await TickAsync(readers, TimeSpan.FromSeconds(1));
        _scans.Should().Be(2);
        readers.View!.Groups.Should().Equal("urn:a");

        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task A_listing_that_took_long_to_fail_still_waits_for_its_backoff()
    {
        _scanFailure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down");
        _scanTakes = TimeSpan.FromSeconds(20);
        var readers = Readers();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);

        var loop = readers.RunAsync(stop.Token);
        await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(readers.PollInterval));
        await TickAsync(readers, TimeSpan.FromSeconds(2));
        _scans.Should().Be(3, "the first two retries are due within a poll");

        // The third failure waits 2 s, counted from when it failed and not from when it began 20 s earlier.
        await TickAsync(readers, TimeSpan.FromSeconds(1));
        _scans.Should().Be(3);
        await TickAsync(readers, TimeSpan.FromSeconds(1));
        _scans.Should().Be(4);

        await stop.CancelAsync();
        await loop;
    }

    // A stream that may be anyone's, and one that is the application's own by its namespace.
    private static StreamKey Shared(string key) => new(key, Own: false);

    private static StreamKey Own(string key) => new(key, Own: true);

    // Advances a poll interval at a time, each once the loop waits again, so every poll of the span has run.
    private async Task TickAsync(StreamReaders readers, TimeSpan span)
    {
        for (var elapsed = TimeSpan.Zero; elapsed < span; elapsed += readers.PollInterval)
        {
            _clock.Advance(readers.PollInterval);
            await _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(readers.PollInterval));
        }
    }

    private StreamReaders Readers() => new(
        _ =>
        {
            _scans++;
            _clock.Advance(_scanTakes);
            return _scanFailure is { } failure ? Task.FromException<IReadOnlyList<StreamKey>>(failure) : _scan ?? Task.FromResult(_streams);
        },
        _groups,
        _negotiation,
        _clock,
        Interval,
        _ignored,
        NullLogger.Instance);
}
