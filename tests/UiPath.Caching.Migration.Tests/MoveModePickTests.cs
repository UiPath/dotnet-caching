using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

public sealed class MoveModePickTests
{
    private const string App = "Svc";
    private const string Library = "lib:";
    private const string First = "g1";
    private const string Second = "g2";
    private const string Section = "Router";
    private const string NodeList = "caching:nodes";
    private const string RouterField = "node#router";

    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(15);

    /// <summary>How long a start of the instance move that was approved without the entry can still commit, and one step more.</summary>
    private static readonly TimeSpan Settle = TimeSpan.FromSeconds(62);

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    private static readonly MoveKeyNames Names = new(string.Empty, Library, cluster: false);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly MoveRecordServer _source;
    private readonly MoveRecordServer _destination;

    public MoveModePickTests()
    {
        _source = new MoveRecordServer(_clock);
        _destination = new MoveRecordServer(_clock);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static string Claims => Names.Claim(App);

    private string? Entry => _source.Fields(NodeList).SingleOrDefault(name => name.EndsWith(RouterAdvertisement.StartingSuffix, StringComparison.Ordinal));

    [Theory]
    [InlineData("nothing", MoveMode.KeyMove)]
    [InlineData("one group closed", MoveMode.KeyMove)]
    [InlineData("a group open", MoveMode.KeyMove)]
    [InlineData("a group closed before its last stage", MoveMode.KeyMove)]
    [InlineData("all closed and another group open", MoveMode.KeyMove)]
    [InlineData("the new state at Off", MoveMode.KeyMove)]
    [InlineData("all closed", MoveMode.InstanceMove)]
    [InlineData("im pending", MoveMode.InstanceMove)]
    [InlineData("im closed", MoveMode.InstanceMove)]
    [InlineData("im with a key move open again", MoveMode.InstanceMove)]
    [InlineData("im beside a malformed field", MoveMode.InstanceMove)]
    [InlineData("imd open", MoveMode.InstanceMove)]
    [InlineData("the new state at Preparing", MoveMode.InstanceMove)]
    [InlineData("the new state at Done", MoveMode.InstanceMove)]
    public async Task The_records_of_the_two_instances_decide_the_mode(string planted, MoveMode mode)
    {
        Plant(planted);

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(mode);
    }

    [Theory]
    [InlineData("source", "a timeout")]
    [InlineData("source", "a refused command")]
    [InlineData("destination", "a timeout")]
    [InlineData("destination", "a refused command")]
    [InlineData("state", "a timeout")]
    [InlineData("state", "a refused command")]
    [InlineData("node list", "a timeout")]
    [InlineData("node list", "a refused command")]
    public async Task A_record_that_cannot_be_read_gives_no_decision_and_never_the_key_move(string record, string fault)
    {
        var state = Names.State(Second).ToString();
        var (server, key, name) = record switch
        {
            "source" => (_source, Claims, "the claim record on the source instance"),
            "destination" => (_destination, Claims, "the claim record on the destination instance"),
            "node list" => (_source, NodeList, "the node list on the source instance"),
            _ => (_destination, state, "the state record of group 'g2' on the destination instance"),
        };
        Exception failure = fault == "a timeout" ? new RedisTimeoutException(CommandFlags.None, $"timed out: {key}", CommandStatus.Unknown) : new RedisServerException(RedisErrorKind.NoPermission, CommandFlags.None, $"NOPERM {key}");
        server.Before = command => command.Name == "HGETALL" && command.Key == key ? Task.FromException(failure) : Task.CompletedTask;

        var refused = await RefusedAsync(Options());

        refused.Message.Should().Contain($"{name} ({failure.GetType().Name})").And.NotContain(key);
        refused.InnerException.Should().BeNull();
        Entry.Should().BeNull("a process that does not start holds no start of the move");
    }

    [Theory]
    [InlineData("source")]
    [InlineData("destination")]
    [InlineData("state")]
    [InlineData("unknown state")]
    public async Task A_malformed_record_gives_no_decision_and_never_the_key_move(string record)
    {
        switch (record)
        {
            case "source":
                Close(First);
                Close(Second);
                _source.Set(Claims, "im:" + First, "open|nothing");
                break;
            case "destination":
                _destination.Set(Claims, "what", "ever");
                break;
            case "unknown state":
                State("S9");
                break;
            default:
                _destination.Set(Names.State(First).ToString(), StateFields.State, KeyMoveStates.Off);
                _destination.Set(Names.State(First).ToString(), StateFields.Ep, "not a number");
                break;
        }

        (await RefusedAsync(Options())).Message.Should().Contain("malformed");
    }

    [Fact]
    public async Task A_read_that_hangs_ends_and_gives_no_decision()
    {
        var hanging = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _destination.Before = command =>
        {
            hanging.TrySetResult();
            return new TaskCompletionSource().Task.WaitAsync(Ct);
        };
        var pick = MoveModePick.StartAsync(Options(limit: MoveModePickDriver.ReplyBound), Ct);
        await hanging.Task.WaitAsync(Wait, Ct);

        // Every other read of this round has answered, so only the bound of the round is left to fire.
        _clock.Advance(MoveModePickDriver.ReplyBound);

        var refused = await Awaiting(() => pick).Should().ThrowAsync<MoveModePickException>();
        refused.Which.Message.Should().Contain("the claim record on the destination instance (TimeoutException)");
    }

    [Fact]
    public async Task The_reads_are_repeated_until_the_instance_answers()
    {
        var failures = 3;
        _source.Before = command => command.Name == "HGETALL" && Interlocked.Decrement(ref failures) >= 0 ? Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown)) : Task.CompletedTask;

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.KeyMove);
    }

    [Theory]
    [InlineData("im pending", true)]
    [InlineData("all closed", true)]
    [InlineData("imd open", false)]
    [InlineData("the new state at Preparing", false)]
    public async Task One_piece_of_evidence_decides_while_the_other_instance_does_not_answer(string planted, bool onSource)
    {
        Plant(planted);
        (onSource ? _destination : _source).Before = _ => Task.FromException(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "down"));

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.InstanceMove);
    }

    [Theory]
    [InlineData("app:", ":", false)]
    [InlineData("app:", ":", true)]
    [InlineData("{app}:", ":", false)]
    [InlineData("{app}:", ":", true)]
    [InlineData("app-", "-", true)]
    [InlineData("", "/", false)]
    public async Task The_pick_reads_the_keys_a_router_uses(string prefix, string separator, bool cluster)
    {
        var source = new MoveRecordServer(_clock, prefix);
        var destination = new MoveRecordServer(_clock, prefix);
        var names = new MoveKeyNames(prefix, Library, cluster);
        var nodeList = prefix + RouterServiceCollectionExtensions.NodeListKey(new CacheOptions { Separator = separator[0] }, new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance }).ToString();

        await using var pick = await PickAsync(Options(source.Connector, destination.Connector, settings: ("Separator", separator)));

        source.Commands.Where(command => command.Name == "HGETALL").Select(command => command.Key).Should().BeEquivalentTo([prefix + names.Claim(App), nodeList]);
        source.Commands.Where(command => command.Name == "EVAL").Select(command => command.Key).Distinct().Should().Equal(nodeList);
        destination.Commands.Select(command => command.Key).Should().BeEquivalentTo(
            [prefix + names.Claim(App), prefix + names.State(First).ToString(), prefix + names.State(Second).ToString()]);
    }

    [Fact]
    public async Task With_no_new_instance_the_key_move_is_picked_with_no_command()
    {
        await using var pick = await MoveModePick.StartAsync(
            new MoveModePickOptions { Source = _source.Connector, Groups = [First], KeyNamespace = App, LibraryKeyPrefix = Library, TimeProvider = _clock }, Ct);

        pick.Mode.Should().Be(MoveMode.KeyMove);
        _clock.TimersCreated.Should().Be(0);
        _source.Commands.Should().BeEmpty();
        _destination.Commands.Should().BeEmpty();
    }

    [Fact]
    public async Task One_read_is_one_command_for_each_record_on_the_primary()
    {
        Plant("im pending");

        await using var pick = await PickAsync(Options());

        // The evidence decides at the first read, so each record is read at most once, and none by a scan.
        _source.Commands.Where(command => command.Name == "HGETALL").Select(command => command.Key).Should().OnlyHaveUniqueItems();
        _destination.Commands.Should().OnlyContain(command => command.Name == "HGETALL");
        _destination.Commands.Should().HaveCountLessThanOrEqualTo(3);
        _source.Commands.Concat(_destination.Commands).Should().OnlyContain(command => command.Flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Fact]
    public async Task A_pick_of_the_key_move_sends_its_commands_once_and_waits_for_nothing()
    {
        // The clock never moves, so a pick that waits does not end.
        await using var pick = await MoveModePick.StartAsync(Options(), Ct).WaitAsync(Wait, Ct);

        pick.Mode.Should().Be(MoveMode.KeyMove);
        _source.Commands.Select(command => (command.Name, command.Key)).Should().BeEquivalentTo([("EVAL", NodeList), ("HGETALL", NodeList), ("HGETALL", Claims)], order => order.WithStrictOrdering());
        _destination.Commands.Should().HaveCount(3).And.OnlyContain(command => command.Name == "HGETALL");
    }

    [Theory]
    [InlineData("a node of the key moves")]
    [InlineData("a node of the instance move that left")]
    [InlineData("a library node")]
    [InlineData("a process that starts")]
    public async Task A_node_that_cannot_lead_an_instance_move_brings_no_wait(string listed)
    {
        switch (listed)
        {
            case "a node of the key moves":
                List([NodeAdvert.Km, NodeAdvert.InstanceClaim, NodeAdvert.InstanceListensBoth, NodeAdvert.SendsRefillAndKeptHashWrites, NodeAdvert.SimpleEvidence, "kmg=g1"]);
                break;
            case "a node of the instance move that left":
                List([NodeAdvert.Km, InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent], left: true);
                break;
            case "a library node":
                ListText("other", "lib=4.0.0;inst=other;vr=json");
                break;
            default:
                ListText("other" + RouterAdvertisement.StartingSuffix, new RouterAdvertisement("other", "1", [RouterAdvertisement.Starting]).Encode());
                break;
        }

        await using var pick = await MoveModePick.StartAsync(Options(), Ct).WaitAsync(Wait, Ct);

        pick.Mode.Should().Be(MoveMode.KeyMove);
    }

    /// <summary>What a node runs is told by its entry, so one that does not surely tell the key move is taken for a node of the instance move.</summary>
    [Theory]
    [InlineData("a router with no token")]
    [InlineData("a router with unknown tokens")]
    [InlineData("a router with an unknown token of an instance move")]
    [InlineData("an entry of another kind")]
    [InlineData("an entry with no stamp")]
    public async Task An_entry_that_does_not_surely_belong_to_the_key_moves_brings_the_wait_back(string listed)
    {
        switch (listed)
        {
            case "a router with no token":
                List([]);
                break;
            case "a router with unknown tokens":
                List(["zz", "yy=1"]);
                break;
            case "a router with an unknown token of an instance move":
                List([NodeAdvert.Km, NodeAdvert.InstanceClaim, "im_other=1"]);
                break;
            case "an entry of another kind":
                ListText("other", "kind=other;inst=other");
                break;
            default:
                _source.Set(NodeList, "other", "nothing");
                break;
        }

        var reads = ClaimReads();

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.KeyMove);
        reads.Should().Equal(TimeSpan.Zero, Settle);
    }

    /// <summary>What a leader wrote before it left has to be in the read of the records, so that read is made after the one of the node list.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task A_leader_that_claims_the_instance_move_and_leaves_between_the_reads_is_seen(int round)
    {
        ListInstanceNode();
        var lists = 0;
        var listsAnswered = 0;
        var claims = 0;
        _source.Before = async command =>
        {
            if (command is { Name: "HGETALL", Key: NodeList })
            {
                if (++lists == round)
                {
                    // Claims read beside the list, or before it, get their answer first.
                    for (var i = 0; i < 20_000 && Volatile.Read(ref claims) < round; i++)
                    {
                        await Task.Yield();
                    }

                    if (Volatile.Read(ref claims) == round)
                    {
                        ClaimAndLeave();
                    }
                }

                listsAnswered++;
            }
            else if (command.Name == "HGETALL" && command.Key == Claims && Interlocked.Increment(ref claims) == round && listsAnswered == round)
            {
                ClaimAndLeave();
            }
        };

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.InstanceMove);

        void ClaimAndLeave()
        {
            Plant("im pending");
            List([InstanceMoveRegistrationEvidence.OldLibraryRemoved], left: true);
        }
    }

    [Fact]
    public async Task A_replica_that_shows_an_older_claim_is_not_read()
    {
        Plant("all closed");
        _source.SetOnReplica(Claims, "rt:" + First, Claim(ClaimGrammar.Open, "rt"));

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.InstanceMove);
    }

    [Fact]
    public async Task The_entry_is_in_the_node_list_before_the_first_read_and_holds_a_start()
    {
        IReadOnlyList<NodeAdvert>? sampled = null;
        _source.Before = async command =>
        {
            if (command.Name == "HGETALL" && command.Key == Claims && sampled is null)
            {
                sampled = [];
                sampled = await StartViewAsync();
            }
        };

        await using var pick = await PickAsync(Options());

        // The start of the instance move refuses while a node in this view does not advertise that the old library is out.
        var entry = sampled.Should().ContainSingle().Which;
        entry.Has(InstanceMoveRegistrationEvidence.OldLibraryRemoved).Should().BeFalse();
        entry.Age.Should().Be(TimeSpan.Zero);
    }

    [Fact]
    public async Task Only_the_start_of_the_instance_move_sees_the_entry()
    {
        await using var pick = await PickAsync(Options());

        (await StartViewAsync()).Should().ContainSingle();
        (await new RouterAdvertSource(NodeEntries()).ReadAsync(Ct)).Should().BeEmpty("a key move step would wait for an acknowledgement the process cannot give yet");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_move_that_starts_between_the_two_reads_is_not_a_key_move(bool stateOnly)
    {
        ListInstanceNode();
        var pick = MoveModePick.StartAsync(Options(), Ct);
        await UntilPauseAsync(pick, Interval);
        Plant(stateOnly ? "the new state at Preparing" : "im pending");

        _clock.Advance(Interval);
        await MoveModePickDriver.DriveAsync(pick, _clock, Ct);

        await using var picked = await pick;
        picked.Mode.Should().Be(MoveMode.InstanceMove);
        Entry.Should().BeNull();
    }

    /// <summary>A listed node that runs the instance move may lead it, so a start it approved before the entry was there gets the time to commit.</summary>
    [Theory]
    [InlineData(InstanceMoveRegistrationEvidence.OldLibraryRemoved, 0, null, 62)]
    [InlineData(InstanceMoveRegistrationEvidence.SlotIndependent, 0, null, 62)]
    [InlineData("im_sw=g1@7:id7", 0, null, 62)]
    [InlineData("im_sg=g1@7:id7", 0, null, 62)]
    [InlineData("im_ns=src", 0, null, 62)]
    [InlineData(InstanceMoveRegistrationEvidence.OldLibraryRemoved, 3600, null, 62)]
    [InlineData(InstanceMoveRegistrationEvidence.OldLibraryRemoved, 0, "00:00:20", 22)]
    public async Task A_listed_node_with_an_instance_move_makes_the_pick_read_again_after_an_approval_is_over(string token, int age, string? liveness, int settle)
    {
        List([NodeAdvert.Km, token], age: TimeSpan.FromSeconds(age));
        var reads = ClaimReads();

        await using var pick = await PickAsync(Options(_source.Connector, _destination.Connector, settings: ("Redis:FormatNegotiation:LivenessWindow", liveness ?? "00:02:00")));

        pick.Mode.Should().Be(MoveMode.KeyMove);
        reads.Should().Equal(TimeSpan.Zero, TimeSpan.FromSeconds(settle));
    }

    [Fact]
    public async Task An_entry_the_instance_lost_starts_the_wait_again()
    {
        ListInstanceNode();
        var reads = ClaimReads();
        var pick = MoveModePick.StartAsync(Options(), Ct);
        await UntilPauseAsync(pick, Interval);
        _source.Remove(NodeList, Entry!);

        _clock.Advance(Interval);
        await MoveModePickDriver.DriveAsync(pick, _clock, Ct);

        await using var picked = await pick;
        picked.Mode.Should().Be(MoveMode.KeyMove);
        reads[^1].Should().Be(Interval + Settle);
    }

    [Fact]
    public async Task A_read_that_does_not_show_the_entry_of_the_process_decides_nothing()
    {
        var losses = 1;
        _source.Before = command =>
        {
            if (command is { Name: "HGETALL", Key: NodeList } && Interlocked.Decrement(ref losses) >= 0)
            {
                _source.Remove(NodeList, Entry!);
            }

            return Task.CompletedTask;
        };

        await using var pick = await PickAsync(Options());

        pick.Mode.Should().Be(MoveMode.KeyMove);
        _source.Commands.Count(command => command is { Name: "HGETALL", Key: NodeList }).Should().Be(2);
        Entry.Should().NotBeNull();
    }

    [Fact]
    public async Task An_entry_the_instance_never_keeps_gives_no_decision()
    {
        _source.Before = command =>
        {
            if (command is { Name: "HGETALL", Key: NodeList })
            {
                _source.Remove(NodeList, Entry!);
            }

            return Task.CompletedTask;
        };

        (await RefusedAsync(Options())).Message.Should().Contain("the node list on the source instance (without the entry of this process)");
    }

    [Fact]
    public async Task An_entry_that_cannot_be_written_gives_no_decision()
    {
        _source.Before = command => command.Name == "EVAL" ? Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown)) : Task.CompletedTask;

        (await RefusedAsync(Options())).Message.Should().Contain("the node list on the source instance");
    }

    [Fact]
    public async Task A_pick_of_the_instance_move_leaves_no_entry()
    {
        Plant("all closed");

        await using var pick = await PickAsync(Options());

        _source.Commands.Should().Contain(command => command.Name == "EVAL");
        Entry.Should().BeNull();
    }

    [Fact]
    public async Task A_cancelled_start_leaves_no_entry()
    {
        ListInstanceNode();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var pick = MoveModePick.StartAsync(Options(), stop.Token);
        await UntilPauseAsync(pick, Interval);
        Entry.Should().NotBeNull();

        await stop.CancelAsync();

        await Awaiting(() => pick).Should().ThrowAsync<OperationCanceledException>();
        Entry.Should().BeNull();
    }

    [Fact]
    public async Task The_entry_is_refreshed_until_the_pick_is_disposed()
    {
        var pick = await PickAsync(Options());
        await UntilRefreshWaitsAsync();
        var stamp = _source.Get(NodeList, Entry!);
        await RefreshAsync();
        _source.Get(NodeList, Entry!).Should().NotBe(stamp);

        await pick.DisposeAsync();
        await pick.DisposeAsync();

        Entry.Should().BeNull();
    }

    [Fact]
    public async Task The_entry_of_the_router_replaces_the_one_of_the_pick()
    {
        await using var pick = await PickAsync(Options());
        _source.Set(NodeList, RouterField, "1|kind=router;inst=node;build=;mig=");
        var removed = Signal("HDEL");

        pick.HandOver(RouterField, NullLogger.Instance);

        await removed.WaitAsync(Wait, Ct);
        await UntilAsync(() => Entry is null);
        _source.Fields(NodeList).Should().Equal(RouterField);
    }

    [Fact]
    public async Task A_refresh_under_way_at_the_hand_over_does_not_put_the_entry_back()
    {
        await using var pick = await PickAsync(Options());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var refreshing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await UntilRefreshWaitsAsync();
        _source.Before = command =>
        {
            if (command.Name != "EVAL")
            {
                return Task.CompletedTask;
            }

            refreshing.TrySetResult();
            return release.Task;
        };
        _clock.Advance(Interval);
        await refreshing.Task.WaitAsync(Wait, Ct);

        _source.Set(NodeList, RouterField, "1|kind=router;inst=node;build=;mig=");
        pick.HandOver(RouterField, NullLogger.Instance);
        release.SetResult();
        await UntilAsync(() => Entry is null);
        await pick.DisposeAsync();

        _source.Fields(NodeList).Should().Equal(RouterField);
        _source.Commands[^1].Name.Should().Be("HDEL");
    }

    [Fact]
    public async Task An_entry_of_the_router_in_another_list_keeps_the_one_of_the_pick()
    {
        await using var pick = await PickAsync(Options());
        var logger = new CountingLogger();
        await UntilRefreshWaitsAsync();

        pick.HandOver(RouterField, logger);
        await UntilAsync(() => logger.Warnings == 1);
        await RefreshAsync();

        Entry.Should().NotBeNull();
        logger.Warnings.Should().Be(1);
    }

    [Fact]
    public async Task Two_connectors_and_a_logger_are_enough_for_a_pick()
    {
        var logger = new CountingLogger();
        var failures = 2;
        _destination.Before = _ => Interlocked.Decrement(ref failures) >= 0 ? Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown)) : Task.CompletedTask;

        await using var pick = await PickAsync(new MoveModePickOptions
        {
            Source = _source.Connector,
            Destination = _destination.Connector,
            Groups = [First],
            KeyNamespace = App,
            LibraryKeyPrefix = Library,
            Logger = logger,
            TimeProvider = _clock,
        });

        pick.Mode.Should().Be(MoveMode.KeyMove);
        logger.Warnings.Should().Be(1);
    }

    /// <summary>The old instance can have loaded an older snapshot, which shows a move that is over as under way, so it does not decide alone.</summary>
    [Theory]
    [InlineData("nothing")]
    [InlineData("a group open")]
    [InlineData("one group closed")]
    public async Task The_old_instance_alone_does_not_decide_for_the_key_move(string planted)
    {
        Plant(planted);
        _destination.Before = _ => Task.FromException(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "down"));

        await RefusedAsync(Options());
    }

    [Fact]
    public async Task The_repeats_end_within_the_limit_in_total()
    {
        var begun = _clock.GetUtcNow();
        _destination.Before = _ => Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown));

        await RefusedAsync(Options());

        (_clock.GetUtcNow() - begun).Should().Be(new MoveModePickOptions { Source = _source.Connector, Groups = [First], KeyNamespace = App, LibraryKeyPrefix = Library }.ReadLimit);
    }

    [Fact]
    public async Task A_pause_longer_than_the_limit_ends_with_the_limit()
    {
        var begun = _clock.GetUtcNow();
        _destination.Before = _ => Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown));

        await RefusedAsync(Options(pause: TimeSpan.FromMinutes(5)));

        (_clock.GetUtcNow() - begun).Should().Be(TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task The_repeats_before_and_after_the_wait_share_one_limit()
    {
        ListInstanceNode();
        var pick = MoveModePick.StartAsync(Options(), Ct);
        await UntilPauseAsync(pick, Interval);
        var begun = _clock.GetUtcNow();
        _destination.Before = _ => Task.FromException(new RedisTimeoutException(CommandFlags.None, "no answer", CommandStatus.Unknown));
        _clock.Advance(Interval);

        await Awaiting(async () =>
        {
            await MoveModePickDriver.DriveAsync(pick, _clock, Ct);
            return await pick;
        }).Should().ThrowAsync<MoveModePickException>();

        (_clock.GetUtcNow() - begun).Should().Be(Settle + TimeSpan.FromSeconds(30));
    }

    [Theory]
    [InlineData("one connector", "*separate connectors*")]
    [InlineData("no interval", "*AdvertiseInterval*")]
    public async Task Options_that_cannot_give_a_pick_are_refused(string fault, string message)
    {
        var options = fault == "one connector"
            ? Options(_source.Connector, _source.Connector)
            : Options(_source.Connector, _destination.Connector, settings: ("Redis:FormatNegotiation:AdvertiseInterval", "00:00:00"));

        await Awaiting(() => MoveModePick.StartAsync(options, Ct)).Should().ThrowAsync<InvalidOperationException>().WithMessage(message);
    }

    private static Func<Task<MoveModePick>> Awaiting(Func<Task<MoveModePick>> start) => start;

    private static string Claim(string status, string kind, string cert = "") => $"{status}|{new string('a', 32)}|{kind}|{cert}";

    private static IConfiguration Configuration(params (string Key, string Value)[] settings) =>
        new ConfigurationBuilder().AddInMemoryCollection(settings.ToDictionary(setting => $"{Section}:{setting.Key}", setting => (string?)setting.Value)).Build();

    private static async Task UntilAsync(Func<bool> condition)
    {
        for (var i = 0; i < 200_000 && !condition(); i++)
        {
            await Task.Yield();
            Ct.ThrowIfCancellationRequested();
        }

        condition().Should().BeTrue();
    }

    private MoveModePickOptions Options(TimeSpan? limit = null, TimeSpan? pause = null) => Options(_source.Connector, _destination.Connector, limit, pause);

    private MoveModePickOptions Options(IRedisConnector source, IRedisConnector? destination, TimeSpan? limit = null, TimeSpan? pause = null, params (string Key, string Value)[] settings) => new()
    {
        Source = source,
        Destination = destination,
        Groups = [First, Second],
        KeyNamespace = App,
        LibraryKeyPrefix = Library,
        Configuration = Configuration(settings),
        SectionName = Section,
        ReadLimit = limit ?? TimeSpan.FromSeconds(30),
        RetryPause = pause ?? TimeSpan.FromSeconds(1),
        TimeProvider = _clock,
    };

    private void Close(string group, string stage = KeyMoveStates.Done) => _source.Set(Claims, "rt:" + group, Claim(ClaimGrammar.Closed, "rt", "3:" + stage));

    private void Plant(string records)
    {
        switch (records)
        {
            case "nothing":
                break;
            case "one group closed":
                Close(First);
                break;
            case "a group open":
                Close(First);
                _source.Set(Claims, "rt:" + Second, Claim(ClaimGrammar.Open, "rt"));
                break;
            case "a group closed before its last stage":
                Close(First);
                Close(Second, KeyMoveStates.Off);
                break;
            case "all closed and another group open":
                Plant("all closed");
                _source.Set(Claims, "rt:g3", Claim(ClaimGrammar.Open, "rt"));
                break;
            case "all closed":
                Close(First);
                Close(Second);
                break;
            case "im pending":
                _source.Set(Claims, "im:" + First, Claim(ClaimGrammar.Pending, "inst"));
                break;
            case "im closed":
                _source.Set(Claims, "im:" + First, Claim(ClaimGrammar.Closed, "inst", "9:S5"));
                break;
            case "im with a key move open again":
                Plant("im closed");
                _source.Set(Claims, "rt:" + First, Claim(ClaimGrammar.Open, "rt"));
                break;
            case "im beside a malformed field":
                Plant("im pending");
                _source.Set(Claims, "rt:" + First, "open|nothing");
                break;
            case "imd open":
                _destination.Set(Claims, "imd:" + Second, Claim(ClaimGrammar.Open, "inst"));
                break;
            case "the new state at Off":
                State(KeyMoveStates.Off);
                break;
            case "the new state at Preparing":
                State(KeyMoveStates.Preparing);
                break;
            case "the new state at Done":
                State(KeyMoveStates.Done);
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(records), records, null);
        }
    }

    private void State(string state)
    {
        var key = Names.State(Second).ToString();
        _destination.Set(key, StateFields.State, state);
        _destination.Set(key, StateFields.Ep, "7");
        _destination.Set(key, StateFields.Id, "id7");
    }

    private void ListInstanceNode() => List([NodeAdvert.Km, InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent]);

    private void List(IReadOnlyList<string> tokens, TimeSpan age = default, bool left = false) =>
        ListText("other" + RouterAdvertisement.FieldSuffix, new RouterAdvertisement("other", "1", tokens, left).Encode(), age);

    private void ListText(string field, string text, TimeSpan age = default) =>
        _source.Set(NodeList, field, $"{(_clock.GetUtcNow() - age).ToUnixTimeMilliseconds()}|{text}");

    /// <summary>When each read of the claims on the source began, from now on.</summary>
    private List<TimeSpan> ClaimReads()
    {
        var begun = _clock.GetUtcNow();
        var reads = new List<TimeSpan>();
        _source.Before = command =>
        {
            if (command.Name == "HGETALL" && command.Key == Claims)
            {
                reads.Add(_clock.GetUtcNow() - begun);
            }

            return Task.CompletedTask;
        };
        return reads;
    }

    private RouterAdvertisementStore NodeEntries() => new(_ => ValueTask.FromResult(_source.Connector.Database), NodeList);

    private Task<IReadOnlyList<NodeAdvert>> StartViewAsync() => new RouterAdvertSource(NodeEntries()) { ShowsStarting = true }.ReadAsync(Ct);

    private Task<MoveModePick> PickAsync(MoveModePickOptions options) => MoveModePickDriver.PickAsync(options, _clock, Ct);

    private async Task<MoveModePickException> RefusedAsync(MoveModePickOptions options) =>
        (await Awaiting(() => PickAsync(options)).Should().ThrowAsync<MoveModePickException>()).Which;

    private async Task UntilPauseAsync(Task pick, TimeSpan due)
    {
        TimeSpan? pause;
        do
        {
            pause = await MoveModePickDriver.NextPauseAsync(pick, _clock, Ct);
        }
        while (pause is not null && pause != due);
        pause.Should().Be(due);
    }

    private async Task RefreshAsync()
    {
        await UntilRefreshWaitsAsync();
        var written = Signal("EVAL");
        _clock.Advance(Interval);
        await written.WaitAsync(Wait, Ct);
        await UntilRefreshWaitsAsync();
    }

    // The helper that fires the pauses of a pick can take the first wait of its refresh for one more, so a refresh may still run when the pick is there.
    private Task UntilRefreshWaitsAsync() => _clock.WaitForTimersAsync(() => _clock.HasTimerDueIn(Interval));

    private Task Signal(string name)
    {
        var seen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _source.Before = command =>
        {
            if (command.Name == name)
            {
                seen.TrySetResult();
            }

            return Task.CompletedTask;
        };
        return seen.Task;
    }
}
