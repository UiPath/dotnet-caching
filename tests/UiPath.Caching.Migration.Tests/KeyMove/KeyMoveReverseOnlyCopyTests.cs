using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// An overwrite of a cache with no origin on the way back: the standard key holds the only copy, so it moves back first and one step replaces it.
// Whatever happens between two of its steps, another node finds the old value or the new one.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveReverseOnlyCopyTests(RedisFixture fixture)
{
    private const string Copying = "S3";
    private const string Copied = "S4";

    private static readonly SchedulePointStep[] StringSteps =
    [
        SchedulePointStep.ProbeSource,
        SchedulePointStep.Capture,
        SchedulePointStep.ReadSource,
        SchedulePointStep.Publish,
        SchedulePointStep.ConfirmDestination,
        SchedulePointStep.CompareDelete,
        SchedulePointStep.Bump,
    ];

    private static readonly SchedulePointStep[] HashSteps =
    [
        SchedulePointStep.ProbeSource,
        SchedulePointStep.Capture,
        SchedulePointStep.ReadSource,
        SchedulePointStep.StageHash,
        SchedulePointStep.Publish,
        SchedulePointStep.ConfirmDestination,
        SchedulePointStep.CompareDelete,
        SchedulePointStep.HashWrite,
    ];

    public static TheoryData<bool, string, string> Steps
    {
        get
        {
            var rows = new TheoryData<bool, string, string>();
            foreach (var (hash, step) in AllSteps())
            {
                rows.Add(hash, step, Copying);
                rows.Add(hash, step, Copied);
            }

            return rows;
        }
    }

    public static TheoryData<bool, string, string, bool, bool> Losses
    {
        get
        {
            var rows = new TheoryData<bool, string, string, bool, bool>();
            foreach (var (hash, step) in AllSteps())
            {
                foreach (var answerOnly in new[] { false, true })
                {
                    rows.Add(hash, step, Copying, answerOnly, true);
                    rows.Add(hash, step, Copying, answerOnly, false);
                    rows.Add(hash, step, Copied, answerOnly, true);
                }
            }

            return rows;
        }
    }

    public static TheoryData<bool, string, bool, string> UnreadableOverwrites
    {
        get
        {
            var rows = new TheoryData<bool, string, bool, string>();
            foreach (var (hash, state) in new[] { (false, Copying), (false, Copied), (true, Copying), (true, Copied) })
            {
                foreach (var beside in new[] { "nothing", "another node", "lost before 1", "lost after 1", "lost before 2", "lost after 2", "lost before 3", "lost after 3" })
                {
                    rows.Add(hash, state, true, beside);
                    rows.Add(hash, state, false, beside);
                }
            }

            return rows;
        }
    }

    public static TheoryData<bool, string, bool> UnreadableRaces => new()
    {
        { false, Copying, true },
        { false, Copying, false },
        { false, Copied, true },
        { false, Copied, false },
        { true, Copying, true },
        { true, Copying, false },
        { true, Copied, true },
        { true, Copied, false },
    };

    public static TheoryData<bool, string, RedisType, bool> OtherOwners
    {
        get
        {
            var rows = new TheoryData<bool, string, RedisType, bool>();
            foreach (var type in new[] { RedisType.List, RedisType.SortedSet, RedisType.Stream })
            {
                foreach (var hash in new[] { false, true })
                {
                    rows.Add(hash, Copying, type, true);
                    rows.Add(hash, Copying, type, false);
                    rows.Add(hash, Copied, type, true);
                }
            }

            return rows;
        }
    }

    public static TheoryData<string, string, string, bool> HashWritesBeside => Beside(HashSteps, "merge", "remove", "refresh");

    public static TheoryData<string, string, string, bool> StringWritesBeside => Beside(StringSteps, "create", "fill", "refresh");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Losses))]
    public async Task A_lost_connection_at_any_step_leaves_the_old_value_or_the_new_one(bool hash, string step, string state, bool answerOnly, bool scripts)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap, scripts);
        OnFirst(cache, step, () =>
        {
            connection.Lose(answerOnly);
            return Task.CompletedTask;
        });

        var result = await cache.Node.OverwriteAsync();

        cache.Reached.Should().BeTrue();
        var kept = await cache.Peer.ReadAsync();
        kept.Should().BeOneOf(cache.Old, cache.New);
        result.Outcome.Should().Be(IsWrite(step) ? WriteOutcome.Unknown : WriteOutcome.NotSent);

        connection.Restore();
        await cache.Node.RunRetriesAsync();
        (await cache.Peer.ReadAsync()).Should().BeOneOf(kept, cache.New);
        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed);
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
    }

    // The group ends as soon as no standard key is left, and no retry can run after that.
    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_group_that_ends_right_after_a_failed_overwrite_leaves_the_old_value_or_the_new_one(bool hash, string step, string state)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap);
        OnFirst(cache, step, () =>
        {
            connection.Lose(answerOnly: false);
            return Task.CompletedTask;
        });
        await cache.Node.OverwriteAsync();

        await cache.EndGroupAsync();
        connection.Restore();
        await cache.Node.RunRetriesAsync();

        cache.Reached.Should().BeTrue();
        (await cache.InPlaceAsync()).Should().BeOneOf(cache.Old, cache.New);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_process_that_ends_at_any_step_leaves_the_old_value_to_the_next_one(bool hash, string step, string state)
    {
        await using var cache = await StartAsync(hash, state);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        OnFirst(cache, step, () =>
        {
            reached.SetResult();
            return ended.Task;
        });

        var writing = cache.Node.OverwriteAsync();
        try
        {
            (await Task.WhenAny(reached.Task, writing).WaitAsync(Ct)).Should().BeSameAs(reached.Task);

            (await cache.Peer.ReadAsync()).Should().Be(cache.Old);
            await cache.EndGroupAsync();
            (await cache.InPlaceAsync()).Should().Be(cache.Old);
        }
        finally
        {
            ended.SetCanceled(Ct);
        }

        await FluentActions.Awaiting(() => writing).Should().ThrowAsync<OperationCanceledException>();
    }

    // In copied-back a write of some fields is not sent while the standard key is there.
    [Theory]
    [MemberData(nameof(HashWritesBeside))]
    public async Task A_field_write_of_another_node_between_two_steps_never_costs_the_hash(string step, string how, string state, bool connected)
    {
        var changed = how switch { "merge" => "a=1;b=2;c=3;d=4", "remove" => "b=2;c=3", _ => "a=1;b=2;c=3" };

        await WriteBesideAsync(hash: true, step, state, connected, async cache =>
        {
            var peer = (HashNode)cache.Peer;
            var written = await (how switch { "merge" => peer.MergeAsync(), "remove" => peer.RemoveFieldAsync(), _ => peer.RefreshAsync() });
            written.Outcome.Should().BeOneOf(state == Copying ? [WriteOutcome.Committed] : [WriteOutcome.Committed, WriteOutcome.NotSent]);
            return written.Outcome == WriteOutcome.Committed ? changed : cache.Old;
        });
    }

    [Theory]
    [MemberData(nameof(StringWritesBeside))]
    public async Task A_create_a_fill_or_a_refresh_of_another_node_between_two_steps_never_replaces_the_value(string step, string how, string state, bool connected) =>
        await WriteBesideAsync(hash: false, step, state, connected, async cache =>
        {
            var peer = (StringNode)cache.Peer;
            switch (how)
            {
                case "create":
                    (await peer.CreateAsync()).Kind.Should().Be(TryAddKind.Exists);
                    break;
                case "fill":
                    await peer.FillAsync();
                    break;
                default:
                    await peer.RefreshAsync();
                    break;
            }

            return cache.Old;
        });

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_read_and_a_mover_between_two_steps_find_the_old_value_and_never_bring_it_back(bool hash, string step, string state)
    {
        await using var cache = await StartAsync(hash, state);
        string? read = null;
        OnFirst(cache, step, async () =>
        {
            read = await cache.Peer.ReadAsync();
            await cache.Peer.MoveAsync();
        });

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed);
        await cache.Peer.MoveAsync();

        read.Should().Be(cache.Old);
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
        (await cache.InPlaceAsync()).Should().Be(cache.New);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    // The move holds the old value and its fence token while the whole overwrite runs beside it.
    [Theory]
    [InlineData(false, "Capture")]
    [InlineData(false, "ReadSource")]
    [InlineData(false, "Publish")]
    [InlineData(false, "ConfirmDestination")]
    [InlineData(false, "CompareDelete")]
    [InlineData(true, "Capture")]
    [InlineData(true, "ReadSource")]
    [InlineData(true, "StageHash")]
    [InlineData(true, "Publish")]
    [InlineData(true, "ConfirmDestination")]
    [InlineData(true, "CompareDelete")]
    public async Task A_move_that_began_before_an_overwrite_never_brings_the_old_value_back(bool hash, string step)
    {
        await using var cache = await StartAsync(hash, Copying);
        OnFirst(cache, step, async () => (await cache.Peer.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed));

        await cache.Node.MoveAsync();

        cache.Reached.Should().BeTrue();
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
        (await cache.InPlaceAsync()).Should().Be(cache.New);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task An_overwrite_ends_under_the_next_state_when_the_group_moves_on_between_two_steps(bool hash, string step, string state)
    {
        await using var cache = await StartAsync(hash, state);
        OnFirst(cache, step, () => cache.MoveToAsync(Copied));

        (await RunAsync(cache, cache.Node.OverwriteAsync())).Outcome.Should().Be(WriteOutcome.Committed);

        cache.Reached.Should().BeTrue();
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    // The records of the servers hold an identity this node did not read yet, so every script refuses it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_overwrite_whose_node_does_not_know_the_new_state_is_not_sent_and_keeps_the_value(bool hash)
    {
        await using var cache = await StartAsync(hash, Copying);
        OnFirst(cache, hash ? "HashWrite" : "Bump", () => cache.Kit.AdvanceRecordsAsync("k", cache.Kit.Ep + 1, "repaired"));

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.NotSent);
        await cache.Node.RunRetriesAsync();

        cache.Reached.Should().BeTrue();
        (await cache.InPlaceAsync()).Should().Be(cache.Old);
    }

    [Theory]
    [InlineData(false, Copying)]
    [InlineData(false, Copied)]
    [InlineData(true, Copying)]
    [InlineData(true, Copied)]
    public async Task An_overwrite_whose_cache_closes_before_its_write_keeps_the_value(bool hash, string state)
    {
        await using var cache = await StartAsync(hash, state);
        OnFirst(cache, hash ? "HashWrite" : "Bump", () => cache.MoveToAsync("S5"));

        await FluentActions.Awaiting(() => RunAsync(cache, cache.Node.OverwriteAsync())).Should().ThrowAsync<CacheUnavailableException>();

        cache.Reached.Should().BeTrue();
        (await cache.InPlaceAsync()).Should().Be(cache.Old);
    }

    // A full server still runs a delete, so an overwrite that began with one would cost the value.
    [Theory]
    [InlineData(false, Copying)]
    [InlineData(false, Copied)]
    [InlineData(true, Copying)]
    [InlineData(true, Copied)]
    public async Task A_full_server_refuses_the_overwrite_and_keeps_the_value(bool hash, string state)
    {
        RedisKey? full = null;
        await using var cache = await StartAsync(hash, state, db => InterceptingProxy.Wrap(db, (method, args) => method.Name switch
        {
            nameof(IDatabase.StringSetAsync) when full is not null => Task.FromException<bool>(OutOfMemory()),
            nameof(IDatabase.ScriptEvaluateAsync) when full is { } key && args.OfType<RedisKey[]>().Any(keys => keys.Contains(key)) => Task.FromException<RedisResult>(OutOfMemory()),
            _ => InterceptingProxy.Proceed,
        }));
        full = cache.Kit.L("k");

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.NotSent);

        full = null;
        await cache.Node.RunRetriesAsync();
        (await cache.Peer.ReadAsync()).Should().Be(cache.Old);

        static RedisServerException OutOfMemory() => new(RedisErrorKind.OutOfMemory, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.");
    }

    [Theory]
    [InlineData(false, Copying, "large")]
    [InlineData(false, Copied, "large")]
    [InlineData(true, Copying, "large")]
    [InlineData(true, Copied, "large")]
    [InlineData(true, Copying, "one field")]
    [InlineData(true, Copied, "one field")]
    public async Task A_standard_value_that_cannot_move_back_takes_a_delete_and_no_overwrite(bool hash, string state, string why)
    {
        await using var cache = await StartAsync(hash, state);
        var stored = await cache.StoreAsync(why);

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.NotSent);

        cache.Kit.Schedule.Steps.Should().NotContain(SchedulePointStep.SourceDelete);
        (await cache.StandardAsync()).Should().Be(stored);
        (await cache.InPlaceAsync()).Should().BeNull();
        (await cache.Node.RemoveAsync()).Outcome.Should().Be(WriteOutcome.Committed);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed);
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
    }

    // No read can serve the standard value, so its delete costs nothing. It hides an older value that an interrupted write left on the in-place key, so that one is deleted first.
    [Theory]
    [MemberData(nameof(UnreadableOverwrites))]
    public async Task An_overwrite_of_a_standard_value_that_no_read_can_serve_never_shows_the_older_in_place_one(bool hash, string state, bool older, string beside)
    {
        var lostAt = LostAt(beside);
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap);
        if (older)
        {
            await cache.Node.MoveAsync();
        }

        await cache.StoreAsync("unreadable");
        var read = new List<string?>();
        var readAfterPeer = new List<string?>();
        WriteResult? peer = null;
        var changes = 0;
        cache.Kit.Schedule.Hook = async (step, _) =>
        {
            changes += Changes(step) ? 1 : 0;
            if (beside == "another node" && changes == 1 && peer is null)
            {
                peer = await cache.Peer.OverwriteAsync();
            }

            (peer is null ? read : readAfterPeer).Add(await cache.Peer.ReadAsync());
            if (Changes(step) && changes == lostAt)
            {
                connection.Lose(answerOnly: beside.StartsWith("lost after", StringComparison.Ordinal));
            }
        };

        var result = await cache.Node.OverwriteAsync();
        connection.Restore();
        await cache.Node.RunRetriesAsync();

        read.Should().OnlyContain(value => value == null);
        readAfterPeer.Should().AllBe(cache.New, "the other node was told that its value is stored");
        result.Outcome.Should().Be(lostAt switch { 0 => WriteOutcome.Committed, 1 => WriteOutcome.NotSent, _ => WriteOutcome.Unknown });
        (await cache.Peer.ReadAsync()).Should().Be(lostAt == 0 || beside == "lost after 3" ? cache.New : null);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().Be(lostAt == 1 || beside == "lost before 2");
    }

    // Two nodes find the same value unreadable, one of them is answered, and then the other one ends.
    [Theory]
    [MemberData(nameof(UnreadableRaces))]
    public async Task An_acknowledged_overwrite_of_a_standard_value_that_no_read_can_serve_survives_the_overwrite_of_a_node_that_ends(bool hash, string state, bool scripts)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap, scripts);
        await cache.StoreAsync("unreadable");
        WriteResult? peer = null;
        cache.Kit.Schedule.Hook = async (step, _) =>
        {
            if (peer is not null)
            {
                connection.Lose(answerOnly: false);
            }
            else if (Changes(step))
            {
                peer = await cache.Peer.OverwriteAsync();
            }
        };

        await cache.Node.OverwriteAsync();

        peer!.Value.Outcome.Should().Be(WriteOutcome.Committed);
        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
    }

    [Theory]
    [InlineData(Copying, true)]
    [InlineData(Copying, false)]
    [InlineData(Copied, true)]
    [InlineData(Copied, false)]
    public async Task A_create_finds_an_acknowledged_overwrite_of_a_standard_value_that_no_read_can_serve_at_every_step_of_another_one(string state, bool scripts)
    {
        await using var cache = await StartAsync(hash: false, state, scripts: scripts);
        await cache.StoreAsync("unreadable");
        var node = (StringNode)cache.Peer;
        WriteResult? peer = null;
        var created = new List<TryAddKind>();
        cache.Kit.Schedule.Hook = async (step, _) =>
        {
            if (peer is not null)
            {
                created.Add((await node.CreateAsync()).Kind);
            }
            else if (Changes(step))
            {
                peer = await node.OverwriteAsync();
            }
        };

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed);

        peer!.Value.Outcome.Should().Be(WriteOutcome.Committed);
        created.Should().NotBeEmpty().And.AllBeEquivalentTo(TryAddKind.Exists);
    }

    // The value is repaired after the overwrite read it, and the overwrite ends before its write.
    [Theory]
    [InlineData(false, "unreadable", true)]
    [InlineData(false, "unreadable", false)]
    [InlineData(false, "another type", true)]
    [InlineData(false, "another type", false)]
    [InlineData(true, "unreadable", true)]
    [InlineData(true, "unreadable", false)]
    [InlineData(true, "another type", true)]
    [InlineData(true, "another type", false)]
    public async Task An_overwrite_never_deletes_a_standard_value_that_became_readable(bool hash, string was, bool scripts)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, Copying, connection.Wrap, scripts);
        await cache.StoreAsync(was);
        cache.Kit.Schedule.Hook = async (step, _) =>
        {
            if (cache.Reached)
            {
                connection.Lose(answerOnly: false);
            }
            else if (step is SchedulePointStep.CompareDelete or SchedulePointStep.SourceDelete)
            {
                cache.Reached = true;
                await cache.StoreAsync("whole");
            }
        };

        await cache.Node.OverwriteAsync();

        cache.Reached.Should().BeTrue();
        (await cache.Peer.ReadAsync()).Should().Be(cache.Old);
    }

    [Theory]
    [MemberData(nameof(UnreadableRaces))]
    public async Task An_overwrite_replaces_a_standard_key_of_another_type(bool hash, string state, bool scripts)
    {
        await using var cache = await StartAsync(hash, state, scripts: scripts);
        await cache.StoreAsync("another type");

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Committed);

        (await cache.Peer.ReadAsync()).Should().Be(cache.New);
        (await cache.Kit.ExistsAsync(cache.Kit.N("k"))).Should().BeFalse();
    }

    // No delete of the library takes a key of these types, so the overwrite is refused before it changes the older value.
    [Theory]
    [MemberData(nameof(OtherOwners))]
    public async Task An_overwrite_beside_a_standard_key_that_no_delete_takes_keeps_both_keys(bool hash, string state, RedisType type, bool scripts)
    {
        await using var cache = await StartAsync(hash, state, scripts: scripts);
        await cache.Node.MoveAsync();
        (await cache.InPlaceAsync()).Should().Be(cache.Old);
        await (type switch
        {
            RedisType.List => cache.Kit.Db.ListRightPushAsync(cache.Kit.N("k"), "theirs"),
            RedisType.SortedSet => cache.Kit.Db.SortedSetAddAsync(cache.Kit.N("k"), "theirs", 1),
            _ => (Task)cache.Kit.Db.StreamAddAsync(cache.Kit.N("k"), "theirs", "1"),
        });

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.NotSent);

        (await cache.InPlaceAsync()).Should().Be(cache.Old);
        (await cache.Kit.Db.KeyTypeAsync(cache.Kit.N("k"))).Should().Be(type);
    }

    // Two deletes of the standard key are lost, and only the answer of the third one is.
    [Theory]
    [InlineData(false, "overwrite", Copying)]
    [InlineData(false, "overwrite", Copied)]
    [InlineData(true, "overwrite", Copying)]
    [InlineData(true, "overwrite", Copied)]
    [InlineData(true, "field", Copying)]
    [InlineData(true, "refresh", Copying)]
    [InlineData(true, "refresh", Copied)]
    public async Task A_write_whose_last_move_back_succeeds_is_stored(bool hash, string how, string state)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap);
        var deletes = 0;
        cache.Kit.Schedule.Hook = (step, _) =>
        {
            connection.Restore();
            if (step == SchedulePointStep.CompareDelete)
            {
                connection.Lose(answerOnly: ++deletes == 3);
            }

            return Task.CompletedTask;
        };

        var written = await (how switch
        {
            "field" => ((HashNode)cache.Node).MergeAsync(),
            "refresh" => ((HashNode)cache.Node).RefreshAsync(),
            _ => cache.Node.OverwriteAsync(),
        });

        deletes.Should().Be(3);
        written.Outcome.Should().Be(WriteOutcome.Committed);
        (await cache.StandardAsync()).Should().BeNull();
        (await cache.Peer.ReadAsync()).Should().Be(how switch { "field" => cache.Old + ";d=4", "refresh" => cache.Old, _ => cache.New });
    }

    // Reads go past an expired value or a hash of the library's own fields, so what another node stored beside it is the value of the key.
    [Theory]
    [MemberData(nameof(UnreadableRaces))]
    public async Task A_value_beside_a_standard_one_that_reads_go_past_survives_an_overwrite_that_ends_before_its_write(bool hash, string state, bool scripts)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap, scripts);
        await cache.StoreAsync("passed over");
        var stored = await cache.Peer.StoreBesideAsync();
        cache.Kit.Schedule.Hook = async (_, _) =>
        {
            if (!await cache.Kit.ExistsAsync(cache.Kit.N("k")))
            {
                connection.Lose(answerOnly: false);
            }
        };

        (await cache.Node.OverwriteAsync()).Outcome.Should().Be(WriteOutcome.Unknown);

        (await cache.Peer.ReadAsync()).Should().Be(stored);
    }

    private static TheoryData<string, string, string, bool> Beside(SchedulePointStep[] steps, params string[] writes)
    {
        var rows = new TheoryData<string, string, string, bool>();
        foreach (var step in steps)
        {
            foreach (var how in writes)
            {
                rows.Add(step.ToString(), how, Copying, true);
                rows.Add(step.ToString(), how, Copying, false);
                rows.Add(step.ToString(), how, Copied, true);
                rows.Add(step.ToString(), how, Copied, false);
            }
        }

        return rows;
    }

    private static IEnumerable<(bool Hash, string Step)> AllSteps() =>
        [.. StringSteps.Select(s => (false, s.ToString())), .. HashSteps.Select(s => (true, s.ToString()))];

    private static string Text(Dictionary<string, string> fields) => string.Join(';', fields.OrderBy(f => f.Key, StringComparer.Ordinal).Select(f => $"{f.Key}={f.Value}"));

    // The number of the change at which the connection is lost, or 0.
    private static int LostAt(string beside) => beside.StartsWith("lost", StringComparison.Ordinal) ? beside[^1] - '0' : 0;

    private static bool Changes(SchedulePointStep step) => step is SchedulePointStep.Publish or SchedulePointStep.CompareDelete or SchedulePointStep.SourceDelete || IsWrite(step.ToString());

    private static bool IsWrite(string step) => step is nameof(SchedulePointStep.Bump) or nameof(SchedulePointStep.HashWrite);

    // Runs once, at the first visit of the step by the node under test; the other node has no schedule.
    private static void OnFirst(OnlyCopy cache, string at, Func<Task> run) => cache.Kit.Schedule.Hook = async (step, _) =>
    {
        if (!cache.Reached && step.ToString() == at)
        {
            cache.Reached = true;
            await run();
        }
    };

    // A write whose state moved on waits on the clock of the test before it is built again.
    private static async Task<WriteResult> RunAsync(OnlyCopy cache, Task<WriteResult> writing)
    {
        using var ended = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        while (true)
        {
            var waits = cache.Kit.Time.NextTimerAsync(d => d == new KeyMoveOptions().AdmissionPoll, ended.Token);
            if (await Task.WhenAny(writing, waits) == writing)
            {
                await ended.CancelAsync();
                return await writing;
            }

            cache.Kit.Time.Advance(await waits);
        }
    }

    // Another node writes between two steps of the overwrite, which then goes on or loses its connection. The write answers with the value it left.
    private async Task WriteBesideAsync(bool hash, string step, string state, bool connected, Func<OnlyCopy, Task<string>> write)
    {
        var connection = new LostConnection();
        await using var cache = await StartAsync(hash, state, connection.Wrap);
        string? left = null;
        OnFirst(cache, step, async () =>
        {
            left = await write(cache);
            (await cache.Peer.ReadAsync()).Should().Be(left);
            if (!connected)
            {
                connection.Lose(answerOnly: false);
            }
        });

        var result = await cache.Node.OverwriteAsync();
        connection.Restore();
        await cache.Node.RunRetriesAsync();

        left.Should().NotBeNull("the overwrite reached the step");
        var lost = IsWrite(step) ? WriteOutcome.Unknown : WriteOutcome.NotSent;
        result.Outcome.Should().Be(connected ? WriteOutcome.Committed : lost);
        (await cache.Peer.ReadAsync()).Should().Be(connected ? cache.New : left);
    }

    private async Task<OnlyCopy> StartAsync(bool hash, string state, Func<IDatabase, IDatabase>? interceptDb = null, bool scripts = true)
    {
        OnlyCopy cache = hash
            ? new OnlyHash(await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true, maxFields: 8, interceptDb: interceptDb))
            : new OnlyString(await KeyMoveKit.CreateAsync(fixture, scripts, noOrigin: true, interceptDb: interceptDb));
        await cache.Kit.PrepareAsync("k");
        await cache.MoveToAsync(state);
        await cache.StoreAsync("whole");
        return cache;
    }

    // One node of the cache; a hash is written as its sorted fields.
    private abstract class Node(KeyMoveKit kit)
    {
        protected abstract IMoveTarget Mover { get; }

        public abstract Task<WriteResult> OverwriteAsync();

        public abstract Task<WriteResult> RemoveAsync();

        public abstract Task RunRetriesAsync();

        public abstract Task<string?> ReadAsync();

        // What the node was told is stored by its fill.
        public abstract Task<string> StoreBesideAsync();

        public async Task MoveAsync() => await Mover.MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);
    }

    private sealed class StringNode(KeyMoveClient<Item> client, KeyMoveKit kit) : Node(kit)
    {
        protected override IMoveTarget Mover => new KeyMover<Item>(client.Parts, client.Supersession);

        public override async Task<WriteResult> OverwriteAsync() => await client.SetAsync("k", new Item("v1"), null, Ct);

        public override async Task<WriteResult> RemoveAsync() => await client.RemoveAsync("k", Ct);

        public override async Task RunRetriesAsync() => await client.Retries.RunDueAsync(all: true);

        public async Task<TryAddResult<Item>> CreateAsync() => await client.TryAddAsync("k", new Item("other"), null, Ct);

        public async Task<WriteResult> FillAsync() => await client.FillAsync("k", new Item("other"), null, null, Ct);

        public async Task<WriteResult> RefreshAsync() => await client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct);

        public override async Task<string?> ReadAsync() => (await client.ReadAsync("k", Ct)).Value?.Name;

        public override async Task<string> StoreBesideAsync()
        {
            (await FillAsync()).Outcome.Should().Be(WriteOutcome.Committed);
            return "other";
        }
    }

    private sealed class HashNode(KeyMoveHashClient<Item> client, KeyMoveKit kit) : Node(kit)
    {
        protected override IMoveTarget Mover => new HashMover<Item>(client.Parts, client.Promotion, client.ReversePromotion);

        public override async Task<WriteResult> OverwriteAsync() => await client.SetAsync("k", KeyMoveHashKit.Items(("x", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);

        public override async Task<WriteResult> RemoveAsync() => await client.RemoveAsync("k", Ct);

        public override async Task RunRetriesAsync() => await client.Retries.RunDueAsync(all: true);

        public async Task<WriteResult> MergeAsync() => await client.SetAsync("k", KeyMoveHashKit.Items(("d", "4")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

        public async Task<WriteResult> RemoveFieldAsync() => await client.RemoveFieldsAsync("k", ["a"], Ct);

        public async Task<WriteResult> RefreshAsync() => await client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct);

        public override async Task<string?> ReadAsync() => (await client.ReadAsync("k", null, Ct)).Fields is { } fields ? Text(fields.ToDictionary(f => f.Key, f => f.Value!.Name)) : null;

        public override async Task<string> StoreBesideAsync()
        {
            (await client.FillAsync("k", KeyMoveHashKit.Items(("o", "7")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
            return "o=7";
        }
    }

    private abstract class OnlyCopy(KeyMoveKit kit) : IAsyncDisposable
    {
        public KeyMoveKit Kit => kit;

        public bool Reached { get; set; }

        public abstract string Old { get; }

        public abstract string New { get; }

        // The node under test, whose steps the schedule stops at, and another node over connections of its own.
        public abstract Node Node { get; }

        public abstract Node Peer { get; }

        public abstract Task<string> StoreAsync(string what);

        public Task<string?> StandardAsync() => ValueAsync(Kit.N("k"));

        public Task<string?> InPlaceAsync() => ValueAsync(Kit.L("k"));

        public async Task MoveToAsync(string state)
        {
            await Kit.SetStateAsync(state, direction: "rev");
            Kit.SidePlane.Rules = Kit.Plane.Rules;
        }

        // What a mover still finds moves back, and then no node follows the move any more.
        public async Task EndGroupAsync()
        {
            await MoveToAsync(Copying);
            await Peer.MoveAsync();
            await Kit.MoveGateAsync();
            Kit.Plane.Rules = Kit.SidePlane.Rules = GroupRules.Unaffected;
        }

        public abstract ValueTask DisposeAsync();

        protected abstract Task<string?> ValueAsync(string redisKey);
    }

    private sealed class OnlyString : OnlyCopy
    {
        private readonly KeyMoveClient<Item> _peer;

        public OnlyString(KeyMoveKit kit)
            : base(kit)
        {
            _peer = new KeyMoveClient<Item>(kit.Client.Parts with { Plane = kit.SidePlane, Schedule = new RecordingSchedule() });
            Node = new StringNode(kit.Client, kit);
            Peer = new StringNode(_peer, kit);
        }

        public override string Old => "v0";

        public override string New => "v1";

        public override Node Node { get; }

        public override Node Peer { get; }

        public override async Task<string> StoreAsync(string what)
        {
            if (what == "another type")
            {
                await Kit.Db.KeyDeleteAsync(Kit.N("k"));
                await Kit.Db.HashSetAsync(Kit.N("k"), "a", "1");
                return what;
            }

            var value = what switch { "large" => "big:v0", "unreadable" => "junk:v0", "passed over" => "exp:v0", _ => Old };
            await Kit.Db.StringSetAsync(Kit.N("k"), value);
            return value;
        }

        public override async ValueTask DisposeAsync()
        {
            _peer.Dispose();
            await Kit.DisposeAsync();
        }

        protected override Task<string?> ValueAsync(string redisKey) => Kit.GetAsync(redisKey);
    }

    private sealed class OnlyHash : OnlyCopy
    {
        private readonly KeyMoveHashKit _hashes;
        private readonly KeyMoveHashClient<Item> _peer;

        public OnlyHash(KeyMoveHashKit hashes)
            : base(hashes.Kit)
        {
            _hashes = hashes;
            _peer = new KeyMoveHashClient<Item>(hashes.Parts with { Plane = hashes.Kit.SidePlane, Schedule = new RecordingSchedule() });
            Node = new HashNode(hashes.Client, hashes.Kit);
            Peer = new HashNode(_peer, hashes.Kit);
        }

        public override string Old => "a=1;b=2;c=3";

        public override string New => "x=9";

        public override Node Node { get; }

        public override Node Peer { get; }

        public override async Task<string> StoreAsync(string what)
        {
            if (what == "another type")
            {
                await Kit.Db.StringSetAsync(Kit.N("k"), what);
                return what;
            }

            var fields = what switch
            {
                "passed over" => new Dictionary<string, string> { ["_version_"] = "5" },
                "large" => Enumerable.Range(0, 20).ToDictionary(i => $"f{i}", i => $"{i}"),
                "unreadable" => new Dictionary<string, string> { ["a"] = "junk:1", ["b"] = "junk:2" },
                "one field" => new Dictionary<string, string> { ["a"] = "1", ["b"] = "junk:2" },
                _ => new Dictionary<string, string> { ["a"] = "1", ["b"] = "2", ["c"] = "3" },
            };
            await Kit.Db.KeyDeleteAsync(Kit.N("k"));
            await _hashes.SetAsync(Kit.N("k"), fields);
            return Text(fields);
        }

        public override async ValueTask DisposeAsync()
        {
            _peer.Dispose();
            await _hashes.DisposeAsync();
        }

        protected override async Task<string?> ValueAsync(string redisKey) => await _hashes.FieldsAsync(redisKey) is { Count: > 0 } fields ? Text(fields) : null;
    }
}
