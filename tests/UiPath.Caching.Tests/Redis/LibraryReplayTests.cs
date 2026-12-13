using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The router's library path on the Redis-only cache: frames, stamps, tombstones and notes only for a group whose policy writes the library's format, decided per call.</summary>
public class LibraryReplayTests
{
    private const byte FrameHead = 0x0E;
    private const string Library = "messagepack";
    private const string Source = "json";
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 10, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Grace = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy LibraryPolicy = new() { Serializer = new SerializerPolicy { Write = Library } };
    private static readonly string[] LandedBoth = ["a", "b"];
    private static readonly CachePolicy SourcePolicy = new() { Serializer = new SerializerPolicy { Write = Source } };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_set_is_framed_and_stamped_only_under_the_library_policy()
    {
        using var rig = new Rig();

        (await rig.Cache.WriteAsync<string>("a", "v", Start.AddMinutes(5), LibraryPolicy, Ct)).Should().Be(StoreOutcome.Committed);
        (await rig.Cache.WriteAsync<string>("b", "v", Start.AddMinutes(5), SourcePolicy, Ct)).Should().Be(StoreOutcome.Committed);
        (await rig.Cache.WriteAsync<string>("c", "v", Start.AddMinutes(5), null, Ct)).Should().Be(StoreOutcome.Committed);

        var sent = rig.Sent();
        sent.Should().HaveCount(3);
        EntryFrame.TryReadWriteStamp(sent[0], out var stamp).Should().BeTrue("a group that writes the library's format is stamped");
        stamp.Should().Be(rig.Ms);
        sent[1][0].Should().NotBe(FrameHead, "a group before its cutover writes the source's bytes");
        sent[2].Should().Equal(sent[1], "a write with no group policy is bare too");
    }

    [Fact]
    public async Task A_stack_with_no_frame_rule_writes_bare_bytes_whatever_the_policy()
    {
        using var rig = new Rig(frames: false, limit: 0);

        await rig.Cache.WriteAsync<string>("a", "v", Start.AddMinutes(5), LibraryPolicy, Ct);

        rig.Sent().Single()[0].Should().NotBe(FrameHead);
    }

    [Fact]
    public async Task A_delete_leaves_a_stamped_tombstone_only_under_the_library_policy()
    {
        using var rig = new Rig();

        (await rig.Cache.DeleteAsync<string>("a", LibraryPolicy, Ct)).Should().Be(StoreOutcome.Committed);
        (await rig.Cache.DeleteAsync<string>("b", SourcePolicy, Ct)).Should().Be(StoreOutcome.Committed);

        var sent = rig.Sent();
        sent.Should().ContainSingle("only the library's group writes a tombstone");
        TombstoneValue.TryReadStamp(sent[0], out var stamp).Should().BeTrue();
        stamp.Should().Be(rig.Ms);
        rig.Database.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IDatabase.KeyDeleteAsync)).Should().Be(1, "the source's group is deleted as before");
    }

    [Fact]
    public void A_set_and_a_removal_made_with_the_connection_down_are_kept_only_under_the_library_policy_and_answer_the_grace_as_the_window()
    {
        using var rig = new Rig();
        rig.Down();

        rig.NoteSet("a", LibraryPolicy).Should().Be(Grace);
        rig.NoteRemoval("b", LibraryPolicy).Should().Be(Grace);
        rig.NoteSet("c", SourcePolicy).Should().BeNull("before its cutover nothing of a group is kept");
        rig.NoteRemoval("d", null).Should().BeNull();

        rig.Cache.ReplayQueued.Should().Be(2);
    }

    [Fact]
    public void A_note_forgets_the_older_note_of_its_key_even_when_it_keeps_nothing()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy).Should().Be(Grace);

        rig.NoteSet("a", LibraryPolicy).Should().Be(Grace);
        rig.Cache.ReplayQueued.Should().Be(1, "one note per key");
        rig.NoteSet("a", SourcePolicy).Should().BeNull();

        rig.Cache.ReplayQueued.Should().Be(0, "the later write has no note, and the older one must not land over it");
    }

    [Fact]
    public async Task A_write_the_tier_took_forgets_the_older_note_of_its_key()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy);
        rig.NoteRemoval("b", LibraryPolicy);
        rig.Up();

        await rig.Cache.WriteAsync<string>("a", "v", Start.AddMinutes(5), LibraryPolicy, Ct);
        await rig.Cache.DeleteAsync<string>("b", LibraryPolicy, Ct);

        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public void Nothing_is_kept_with_the_limit_off_or_while_the_view_does_not_allow_a_replay()
    {
        using var off = new Rig(limit: 0);
        off.Down();
        off.NoteSet("a", LibraryPolicy).Should().BeNull();
        off.Cache.ReplayQueued.Should().Be(0);

        using var held = new Rig();
        held.Down();
        held.Verdict = ReplayVerdict.Hold;
        held.Publish();
        held.NoteSet("a", LibraryPolicy).Should().BeNull();
        held.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_kept_set_and_a_kept_removal_are_sent_after_the_restore_with_the_stamp_of_their_calls()
    {
        using var rig = new Rig();
        rig.Down();
        var setStamp = rig.Ms;
        rig.NoteSet("a", LibraryPolicy);
        rig.Clock.Advance(TimeSpan.FromSeconds(3));
        var removeStamp = rig.Ms;
        rig.NoteRemoval("b", LibraryPolicy);
        rig.Clock.Advance(TimeSpan.FromSeconds(3));

        await rig.RestoreAsync();

        var scripts = rig.Scripts();
        scripts.Select(s => (string)s[0]!).Should().Equal("S", "R");
        ((long)scripts[0][1]).Should().Be(setStamp, "the stamp of the call, not of the replay");
        ((long)scripts[1][1]).Should().Be(removeStamp);
        ((long)scripts[1][3]).Should().Be((long)Grace.TotalMilliseconds, "the tombstone lives for the grace");
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_kept_set_sent_after_the_restore_keeps_the_deadline_of_its_call()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy);
        rig.Clock.Advance(TimeSpan.FromMinutes(4));

        await rig.RestoreAsync();

        var scripts = rig.Scripts();
        scripts.Should().ContainSingle();
        ((long)scripts[0][3]).Should().Be((long)TimeSpan.FromMinutes(26).TotalMilliseconds, "the set's deadline is 30 minutes from its call, and 4 of them passed while Redis was down");
    }

    [Fact]
    public async Task A_note_is_sent_while_it_is_inside_the_window_and_dropped_after_it()
    {
        using var inside = new Rig();
        inside.Down();
        inside.NoteSet("a", LibraryPolicy);
        inside.Clock.Advance(Grace - TimeSpan.FromSeconds(6));
        await inside.RestoreAsync();
        inside.Scripts().Should().ContainSingle("the grace less the 5 second command timeout has not passed");

        using var outside = new Rig();
        outside.Down();
        outside.NoteSet("a", LibraryPolicy);
        outside.Clock.Advance(Grace - TimeSpan.FromSeconds(4));
        await outside.RestoreAsync();
        outside.Scripts().Should().BeEmpty("its tombstone grace is about to end, so a replay could land over a newer write");
        outside.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_note_asks_the_groups_policy_again_at_the_send_and_ends_unsent_when_the_group_has_moved_back()
    {
        using var rig = new Rig();
        rig.Down();
        var policy = LibraryPolicy;
        rig.NoteSet("a", LibraryPolicy, () => rig.Hold(policy));
        rig.NoteRemoval("b", LibraryPolicy, () => rig.Hold(policy));
        policy = SourcePolicy;

        await rig.RestoreAsync();

        rig.Scripts().Should().BeEmpty("a group that writes the source's format again would have its keys read by the source");
        rig.Cache.ReplayQueued.Should().Be(0, "the notes ended unsent");
        rig.Holds.Should().Be(0, "every hold taken for a send was released");
        rig.HoldsTaken.Should().Be(2);
    }

    [Fact]
    public async Task A_send_holds_the_group_until_it_has_ended_and_a_group_that_stayed_is_sent()
    {
        using var rig = new Rig();
        rig.Down();
        var heldDuringSend = -1;
        rig.OnScript = () => heldDuringSend = rig.Holds;
        rig.NoteSet("a", LibraryPolicy, () => rig.Hold(LibraryPolicy));

        await rig.RestoreAsync();

        rig.Scripts().Should().ContainSingle();
        heldDuringSend.Should().Be(1, "the group is held in the gate's coverage while its write is sent");
        rig.Holds.Should().Be(0);
    }

    [Fact]
    public async Task A_group_that_has_not_cut_over_is_never_framed_by_a_replay_of_another_groups_note()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy);
        rig.NoteSet("b", LibraryPolicy, () => rig.Hold(SourcePolicy));

        await rig.RestoreAsync();

        rig.Scripts().Should().HaveCount(1, "only the note whose group still writes the library's format is sent");
    }

    [Fact]
    public void The_limit_turns_the_replay_scripts_on_and_leaves_the_read_and_rewrite_scripts_off()
    {
        using var on = new Rig();
        on.Cache.ReplayScriptsOn.Should().BeTrue("a replay is a script, and a limit asks for it");
        on.Cache.RewriteScriptsOn.Should().BeFalse("the read path keeps its plain commands");

        using var off = new Rig(limit: 0);
        off.Cache.ReplayScriptsOn.Should().BeFalse("no limit, no replay script");

        using var reads = new Rig(limit: 0, readScripts: true);
        reads.Cache.ReplayScriptsOn.Should().BeTrue("the scripts a node already runs are not refused to a replay");
    }

    [Fact]
    public async Task A_replay_script_the_server_refuses_is_not_sent_again()
    {
        using var rig = new Rig();
        rig.Down();
        rig.ScriptFault = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval' command");
        rig.NoteSet("a", LibraryPolicy);

        await rig.RestoreAsync();

        rig.Cache.ReplayScriptsOn.Should().BeFalse();
        rig.Scripts().Should().ContainSingle();
        rig.Cache.ReplayQueued.Should().Be(1, "a refused script leaves the note for a later view");
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public async Task A_delete_leaves_a_tombstone_unless_the_view_drops_the_limit(int verdict, bool tombstone)
    {
        using var rig = new Rig();
        rig.Verdict = verdict switch { 0 => ReplayVerdict.Open, 1 => ReplayVerdict.Hold, _ => ReplayVerdict.Drop };
        rig.Publish();

        (await rig.Cache.DeleteAsync<string>("a", LibraryPolicy, Ct)).Should().Be(StoreOutcome.Committed);

        rig.Sent().Should().HaveCount(tombstone ? 1 : 0, "a node that does not keep the limit would read a tombstone as a value");
        rig.Database.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IDatabase.KeyDeleteAsync)).Should().Be(tombstone ? 0 : 1);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(2, false)]
    public async Task A_batch_removal_leaves_tombstones_unless_the_view_drops_the_limit(int verdict, bool tombstone)
    {
        using var rig = new Rig();
        rig.Verdict = verdict == 1 ? ReplayVerdict.Hold : ReplayVerdict.Drop;
        rig.Publish();

        await rig.Cache.RemoveAsync<string>([CacheKey.Verbatim("a"), CacheKey.Verbatim("b")], LibraryPolicy, Ct);

        var calls = rig.Database.ReceivedCalls().Select(c => c.GetMethodInfo().Name).ToList();
        calls.Count(n => n == nameof(IDatabase.CreateTransaction)).Should().Be(tombstone ? 1 : 0, "the tombstones of a batch go in one transaction");
        calls.Count(n => n == nameof(IDatabase.KeyDeleteAsync)).Should().Be(tombstone ? 0 : 1);
    }

    [Theory]
    [InlineData("expire")]
    [InlineData("persist")]
    [InlineData("add")]
    [InlineData("create")]
    public async Task A_group_that_leaves_no_tombstone_refreshes_and_loses_an_add_in_one_round_trip(string call)
    {
        using var rig = new Rig();
        rig.ScriptAnswer = call is "add" or "create" ? 0 : 1;
        rig.Database.ClearReceivedCalls();
        var key = CacheKey.Verbatim("a");

        switch (call)
        {
            case "expire":
                await rig.Cache.RefreshAsync<string>(key, TimeSpan.FromMinutes(5), SourcePolicy, Ct);
                break;
            case "persist":
                await rig.Cache.RefreshAsync<string>(key, DateTimeOffset.MaxValue, SourcePolicy, Ct);
                break;
            case "add":
                (await rig.Cache.TryAddAsync<string>(key, "v", TimeSpan.FromMinutes(5), SourcePolicy, Ct)).Should().BeFalse();
                break;
            default:
                await rig.Cache.TryCreateAsync<string>(key, "v", rig.Clock.GetUtcNow().AddMinutes(5), SourcePolicy, Ct);
                break;
        }

        rig.Database.ReceivedCalls().Select(c => c.GetMethodInfo().Name).Should().Equal([nameof(IDatabase.ScriptEvaluateAsync)], "the replay script is on, so the tombstone check runs in the same step");
    }

    [Fact]
    public async Task A_refused_add_script_falls_back_to_the_plain_add_and_turns_the_scripts_off()
    {
        using var rig = new Rig();
        rig.ScriptFault = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval' command");

        (await rig.Cache.TryAddAsync<string>(CacheKey.Verbatim("a"), "v", TimeSpan.FromMinutes(5), SourcePolicy, Ct)).Should().BeTrue();

        rig.Cache.ReplayScriptsOn.Should().BeFalse();
        rig.Database.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IDatabase.StringSetAsync)).Should().Be(1);
    }

    [Fact]
    public async Task A_delete_leaves_a_tombstone_while_the_frame_gate_is_closed()
    {
        using var rig = new Rig();
        rig.GateClosed = true;
        rig.Publish();

        (await rig.Cache.DeleteAsync<string>("a", LibraryPolicy, Ct)).Should().Be(StoreOutcome.Committed);

        rig.Sent().Should().HaveCount(1, "a long outage closes the gate, and the removal must still beat a replayed set");
    }

    [Fact]
    public void A_note_of_a_removal_forgets_the_older_note_of_its_key_even_when_it_keeps_nothing()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy).Should().Be(Grace);

        rig.NoteRemoval("a", SourcePolicy).Should().BeNull();

        rig.Cache.ReplayQueued.Should().Be(0, "the removal has no note, and the older set must not land over it");
    }

    [Fact]
    public void Keys_a_batch_writes_or_removes_lose_their_notes_and_other_keys_keep_theirs()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy);
        rig.NoteRemoval("b", LibraryPolicy);
        rig.NoteSet("c", LibraryPolicy);

        rig.Cache.ForgetNotes([CacheKey.Verbatim("a"), CacheKey.Verbatim("b")]);

        rig.Cache.ReplayQueued.Should().Be(1);
    }

    [Theory]
    [InlineData(1L, true)]
    [InlineData(3L, true)]
    [InlineData(2L, false)]
    public async Task The_peers_are_told_when_a_replayed_write_landed_or_was_already_there_and_not_when_it_lost(long answer, bool told)
    {
        using var rig = new Rig();
        rig.Down();
        rig.ScriptAnswer = answer;
        rig.NoteSet("a", LibraryPolicy);
        rig.NoteRemoval("b", LibraryPolicy);

        await rig.RestoreAsync();

        rig.Landed.Should().Equal(told ? LandedBoth : []);
    }

    [Fact]
    public async Task The_peers_are_not_told_of_a_note_that_ended_unsent()
    {
        using var rig = new Rig();
        rig.Down();
        rig.NoteSet("a", LibraryPolicy, () => rig.Hold(SourcePolicy));

        await rig.RestoreAsync();

        rig.Landed.Should().BeEmpty();
    }

    [Fact]
    public async Task A_peer_announcement_that_fails_does_not_undo_the_replay()
    {
        using var rig = new Rig();
        rig.Down();
        rig.FailLanding = true;
        rig.NoteSet("a", LibraryPolicy);

        await rig.RestoreAsync();

        rig.Scripts().Should().ContainSingle();
        rig.Cache.ReplayQueued.Should().Be(0);
    }

    [Fact]
    public async Task A_tombstone_reads_as_a_miss_that_no_serializer_is_asked_about()
    {
        using var rig = new Rig();
        RedisValue tombstone = TombstoneValue.Create((long)Grace.TotalMilliseconds, rig.Ms, 1);
        rig.Database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(tombstone));

        (await rig.Cache.GetAsync<string>(CacheKey.Verbatim("a"), LibraryPolicy, Ct)).Should().BeNull();
        rig.Logged.Should().BeEmpty("a removal's mark is not a value that failed to decode");
        rig.Telemetry.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(ICachingTelemetryProvider.TrackMetric) && (string)call.GetArguments()[0]! == ValueReader.UnreadableMetric, "nor an unreadable format");
    }

    private sealed class Rig : IDisposable
    {
        private readonly IRedisConnector _connector = Substitute.For<IRedisConnector>();
        private readonly Gate _gate;
        private long _generation;
        private bool _connected = true;

        public Rig(bool frames = true, int limit = 8, bool readScripts = false)
        {
            Clock = new ManualTimeProvider(Start);
            Database = Substitute.For<IDatabase>();
            Database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(true));
            Database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(true));
            Database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(_ =>
            {
                OnScript?.Invoke();
                return ScriptFault is { } fault ? Task.FromException<RedisResult>(fault) : Task.FromResult(RedisResult.Create(ScriptAnswer));
            });
            _connector.Database.Returns(Database);
            _connector.IsConnected.Returns(_ => _connected);
            _connector.Version.Returns(new Version(7, 4));
            var pipelines = Substitute.For<IResiliencePipelineProvider>();
            pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
            Stamps = new WriteStampClock(Clock, TimeSpan.FromHours(1));
            _gate = new Gate(this);
            Cache = new RedisCache(
                _connector,
                new SystemJsonByteSerializerProxy(),
                pipelines,
                Telemetry,
                new RedisCacheOptions
                {
                    ReadScriptsEnabled = readScripts,
                    DisconnectedWriteReplayLimit = limit,
                    LibraryFrames = frames ? new LibraryFrameRule(policy => policy?.Serializer?.Write == Library, Grace) : null,
                },
                new CacheOptions { KeyNamespace = "test" },
                new DefaultCachePolicyFactory(null, null),
                Clock,
                new Recording(Logged))
            {
                FrameWrites = _gate,
                ValueSerializers = new ValueSerializerRegistry([RegistryEntry.Of(Library, new PassthroughValueSerializer(0x10))]),
            };
            Publish();
            Sample();
            Cache.StartReplay();
        }

        public ICachingTelemetryProvider Telemetry { get; } = Substitute.For<ICachingTelemetryProvider>();

        public ManualTimeProvider Clock { get; }

        public IDatabase Database { get; }

        public WriteStampClock Stamps { get; }

        public RedisCache Cache { get; }

        public bool GateClosed { get; set; }

        public ReplayVerdict Verdict { get; set; } = ReplayVerdict.Open;

        public ReplayView View { get; private set; } = ReplayView.None;

        public Action? OnScript { get; set; }

        /// <summary>What the replay script answers: 1 written, 2 lost, 3 the same.</summary>
        public long ScriptAnswer { get; set; } = 1;

        /// <summary>What the replay script throws instead of answering.</summary>
        public Exception? ScriptFault { get; set; }

        /// <summary>The keys whose note told the peers that the write had landed, in order.</summary>
        public List<string> Landed { get; } = [];

        /// <summary>What the cache logged at a warning or worse.</summary>
        public List<string> Logged { get; } = [];

        /// <summary>Whether telling the peers throws.</summary>
        public bool FailLanding { get; set; }

        /// <summary>Holds taken and not yet released.</summary>
        public int Holds { get; private set; }

        public int HoldsTaken { get; private set; }

        public long Ms => Clock.GetUtcNow().ToUnixTimeMilliseconds();

        public void Down() => _connected = false;

        public void Up() => _connected = true;

        public void Publish() => View = new ReplayView(Verdict, ++_generation);

        public void Sample() => Stamps.Observe(Ms, Ms, Ms);

        public WriteHold Hold(CachePolicy? policy)
        {
            Holds++;
            HoldsTaken++;
            return new WriteHold(policy, new Release(this));
        }

        public TimeSpan? NoteSet(string key, CachePolicy? policy, Func<WriteHold>? current = null) =>
            ((IWriteNotes)Cache).NoteWrite<string>(key, "v", Start.AddMinutes(30), policy, current ?? (() => new WriteHold(policy, null)), Landing(key), Ct);

        public TimeSpan? NoteRemoval(string key, CachePolicy? policy, Func<WriteHold>? current = null) =>
            ((IWriteNotes)Cache).NoteRemoval<string>(key, policy, current ?? (() => new WriteHold(policy, null)), Landing(key), Ct);

        public async Task RestoreAsync()
        {
            Up();
            _connector.OnConnectionRestored += Raise.Event<EventHandler>(_connector, EventArgs.Empty);
            Task drain;
            do
            {
                drain = Cache.ReplayDrain;
                await drain.WaitAsync(TimeSpan.FromSeconds(30), Ct);
            }
            while (!ReferenceEquals(drain, Cache.ReplayDrain));
        }

        /// <summary>The values each write or tombstone stored, in order.</summary>
        public List<byte[]> Sent() =>
            [.. Database.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(IDatabase.StringSetAsync)).Select(c => ((byte[]?)(RedisValue)c.GetArguments()[1]!)!)];

        /// <summary>The arguments of each replay script sent, in order.</summary>
        public List<RedisValue[]> Scripts() =>
            [.. Database.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync)).Select(c => (RedisValue[])c.GetArguments()[2]!)];

        public void Dispose() => Cache.Dispose();

        private Func<ValueTask> Landing(string key) => () =>
        {
            Landed.Add(key);
            return FailLanding ? throw new InvalidOperationException("peers unreachable") : ValueTask.CompletedTask;
        };

        private sealed class Recording(List<string> logged) : ILogger<RedisCache>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel >= LogLevel.Warning)
                {
                    logged.Add(formatter(state, exception));
                }
            }
        }

        private sealed class Release(Rig rig) : IDisposable
        {
            public void Dispose() => rig.Holds--;
        }
    }

    private sealed class Gate(Rig rig) : IEntryFrameWrites
    {
        private readonly List<Action> _handlers = [];

        public bool Configured => true;

        public bool Allowed => !rig.GateClosed;

        public WriteStampClock? StampClock => rig.Stamps;

        public ReplayView ReplayView => rig.View;

        public long WriteStampNow() => rig.Ms;

        public long NoteStampNow() => rig.Ms;

        // The view the service takes after a restore: a newer view and a clock sample.
        public Task ReadViewAsync(CancellationToken cancellationToken)
        {
            rig.Publish();
            rig.Sample();
            return Task.CompletedTask;
        }

        public IDisposable OnView(Action handler)
        {
            _handlers.Add(handler);
            return new Handle(_handlers, handler);
        }

        private sealed class Handle(List<Action> handlers, Action handler) : IDisposable
        {
            public void Dispose() => handlers.Remove(handler);
        }
    }
}
