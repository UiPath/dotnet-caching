using System.Collections.Concurrent;
using System.Collections.Immutable;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.MovingCacheCalls;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Takes a group with string and hash caches, with and without an origin, to its standard keys and back while it is read and written.</summary>
[Collection("RedisIntegration")]
public sealed class GroupRollbackTests(RedisFixture fixture)
{
    private const int LargeHash = 700;
    private const int DriverSteps = 50;
    private static readonly TimeSpan TenDays = TimeSpan.FromDays(10);
    private static readonly TimeSpan SourceDeletePoll = new KeyMoveOptions().SourceDeletePoll;
    private static readonly string[] Still = ["still-0", "still-1", "still-2"];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_group_moves_and_moves_back_under_traffic_with_no_old_read_and_no_refused_write(bool cluster)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, cluster, mixed: true);
        await SeedStillKeysAsync(host);
        var before = await SnapshotAsync(host);
        var journey = new Journey(host);
        await using (var traffic = new CacheTraffic(journey.Workers))
        {
            await traffic.RunUntilAsync(MoveAsync(host, journey));
            await traffic.RunUntilAsync(MoveBackAsync(host, journey));
            journey.Stop();
            await traffic.FinishAsync();
        }

        journey.Refused.Should().BeEmpty("a write may be refused only while its stage takes no write");
        if (!cluster)
        {
            // A cluster changes the stage slot by slot, so more than one write can land its first step under the old stage and meet the new one at its second.
            journey.Overtaken.GroupBy(write => write).Where(writes => writes.Count() > 1).Should().BeEmpty("a stage change catches at most the one write a writer has under way");
        }

        foreach (var subject in journey.Subjects)
        {
            await subject.AssertLastWriteAsync(Ct);
        }

        foreach (var cache in Caches)
        {
            (await host.KeysOfAsync(cache, MoveSide.Standard)).Should().BeEmpty($"{cache} is back on its in-place keys");
            var held = journey.Subjects.Where(subject => subject.CacheId == cache && subject.Holds).Select(subject => subject.Key);
            (await host.KeysOfAsync(cache, MoveSide.InPlace)).Should().BeEquivalentTo(held.Concat(Still).Select(key => host.KeyOf(cache, MoveSide.InPlace, key)));
        }

        var after = await SnapshotAsync(host);
        after.Keys.Should().BeEquivalentTo(before.Keys);
        foreach (var (key, (content, life)) in after)
        {
            content.Should().Equal(before[key].Content, $"{key} was not written, so the move and the move back leave it as it was");
            life.Should().BeLessThanOrEqualTo(before[key].Life).And.BeGreaterThan(before[key].Life - Hour);
        }
    }

    // The in-place hash is back as if whoever moved it had ended between its publish and its delete.
    [Theory]
    [InlineData(MovingCacheHost.RowsId)]
    [InlineData(MovingCacheHost.KeptRowsId)]
    public async Task A_write_of_some_fields_beside_a_move_that_ended_before_its_delete_is_stored(string cache)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        (await SetValueAsync(host, cache, "k", 1)).Should().BeTrue();
        var inPlace = host.KeyOf(cache, MoveSide.InPlace, "k");
        var stored = await host.Db.KeyDumpAsync(inPlace);
        await EnterCopyingAsync(host);
        (await ReadValueAsync(host, cache, "k")).Should().Be(1);
        await host.Db.KeyRestoreAsync(inPlace, stored!, Hour);
        var options = new HashCacheEntryOptions(TimeToLive: Hour, SetOption: HashCacheSetOption.HashReplace);
        await host.FollowServerTimeAsync();

        // Only the waits of the write move the clock: other loops of the host wait as long, and would end the lease of the stage while the write is under way.
        var timers = host.Clock.FollowTimers();
        var writing = host.Rows(cache).SetAsync(CacheKey.Verbatim("k"), new Dictionary<string, List<long>?> { ["b"] = [2] }, options, Ct).AsTask();
        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        while (await Task.WhenAny(writing, timers.ReadAsync(waiting.Token).AsTask()) is Task<TimeSpan> timer)
        {
            if (await timer == SourceDeletePoll)
            {
                host.Clock.Advance(SourceDeletePoll);
            }
        }

        await waiting.CancelAsync();
        (await writing).Should().BeTrue();
        (await host.KeysOfAsync(cache, MoveSide.InPlace)).Should().BeEmpty();
        (await host.Rows(cache).GetAsync(CacheKey.Verbatim("k"), Ct)).Should().BeEquivalentTo(new Dictionary<string, List<long>?> { ["a"] = [1], ["b"] = [2] });
    }

    // The mover leaves such a key on its standard side, so a read serves it there and a write does not move it: it would land on a key of another cache, or on one nobody reads.
    [Theory]
    [InlineData(MovingCacheHost.StrayKey)]
    [InlineData(MovingCacheHost.OneWayKey)]
    public async Task A_standard_key_that_does_not_map_back_is_served_and_moved_by_no_cache(string key)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await host.SeedAsync("kept", [7]);
        await EnterCopyingAsync(host);
        string[] others = [MovingCacheHost.TextsId, MovingCacheHost.RowsId, MovingCacheHost.KeptRowsId];
        foreach (var cache in others)
        {
            (await SetValueAsync(host, cache, "plain", 1)).Should().BeTrue();
            (await host.Db.KeyCopyAsync(host.KeyOf(cache, MoveSide.Standard, "plain"), host.KeyOf(cache, MoveSide.Standard, key)).WaitAsync(Ct)).Should().BeTrue();
        }

        await host.SetStageAsync(2);
        await host.AdvanceAsync("S1", "rev");
        await host.AdvanceAsync("S3", "rev");

        foreach (var cache in others)
        {
            (await ReadValueAsync(host, cache, "plain")).Should().Be(1);
            (await host.Db.KeyExistsAsync(host.KeyOf(cache, MoveSide.InPlace, "plain")).WaitAsync(Ct)).Should().BeTrue($"a read of {cache} moves a key that maps back");
            (await ReadValueAsync(host, cache, key)).Should().Be(1);
            if (cache != MovingCacheHost.TextsId)
            {
                (await host.Rows(cache).SetAsync(CacheKey.Verbatim(key), new Dictionary<string, List<long>?> { ["b"] = [2] }, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Ct)).Should().BeFalse();
                (await host.Rows(cache).RefreshAsync(CacheKey.Verbatim(key), Hour, Ct)).Should().BeFalse();
            }

            (await ReadValueAsync(host, cache, key)).Should().Be(1);
            (await host.Db.KeyExistsAsync(host.KeyOf(cache, MoveSide.Standard, key)).WaitAsync(Ct)).Should().BeTrue($"the standard key of {cache} stays");
        }

        (await SetValueAsync(host, MovingCacheHost.KeptRowsId, key, 2)).Should().BeFalse();
        (await ReadValueAsync(host, MovingCacheHost.KeptRowsId, key)).Should().Be(1);
        (await host.InPlaceKeysAsync()).Should().Equal(host.InPlace("kept"));
        await host.AssertValueAsync("kept", [7]);
        foreach (var cache in others)
        {
            (await host.KeysOfAsync(cache, MoveSide.InPlace)).Should().Equal(host.KeyOf(cache, MoveSide.InPlace, "plain"));
        }
    }

    // A write whose second step was lost leaves the older value on the in-place key. A delete in copying-back takes the standard key away first, so that stage must never begin beside such a value.
    [Theory]
    [InlineData(MovingCacheHost.CacheId, false)]
    [InlineData(MovingCacheHost.CacheId, true)]
    [InlineData(MovingCacheHost.KeptRowsId, false)]
    [InlineData(MovingCacheHost.KeptRowsId, true)]
    public async Task Copying_back_never_begins_beside_an_older_in_place_value_that_a_forward_write_left(string cache, bool sweepFails)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        (await SetValueAsync(host, cache, "k", 1)).Should().BeTrue();
        await EnterCopyingAsync(host);
        var older = host.KeyOf(cache, MoveSide.InPlace, "k");
        host.LostKey = older;
        await SetValueAsync(host, cache, "k", 2);
        await host.EndRetriesAsync(cache);
        await AssertLeftAsync("the write lost its second step");

        await host.SetStageAsync(2);
        host.LostKey = sweepFails ? older : null;
        await host.AdvanceAsync("S1", "rev");
        for (var step = 0; sweepFails && step < 5; step++)
        {
            await host.ExpectAlertAsync("stage_pending", KeyMoveGateIds.ReverseRetire);
            (await host.StateAsync()).Should().Match<StateRecord>(state => state.State == "S1" && state.Direction == "rev");
            await AssertLeftAsync("no sweep could delete the older value");
        }

        host.LostKey = null;
        await host.AdvanceAsync("S3", "rev");

        (await host.Db.KeyExistsAsync(older).WaitAsync(Ct)).Should().BeFalse("the older value is gone when copying-back begins");
        (await host.MarkerOfAsync(older)).Should().BeNull();
        (await ReadValueAsync(host, cache, "k")).Should().Be(2);
        (await RemoveValueAsync(host, cache, "k")).Should().BeTrue();
        (await ReadValueAsync(host, cache, "k")).Should().BeNull();

        async Task AssertLeftAsync(string why)
        {
            (await host.Db.KeyExistsAsync(older).WaitAsync(Ct)).Should().BeTrue(why);
            (await host.MarkerOfAsync(older)).Should().NotBeNull(why);
            (await ReadValueAsync(host, cache, "k")).Should().Be(2, "the standard key is read first");
        }
    }

    private static async Task MoveAsync(MovingCacheHost host, Journey journey)
    {
        await journey.RoundsAsync();
        journey.WritesMayClose = true;
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await journey.AdvanceAsync("S1", "fwd");
        await journey.AdvanceAsync("S2", "fwd");
        await journey.AdvanceAsync("S3", "fwd");
        journey.WritesMayClose = false;
        await journey.RoundsAsync();
        await host.StartMoverAsync();
        await host.WaitForCleanMoverPassAsync();
        await host.SetStageAsync(4);
        await journey.AdvanceAsync("S4", "fwd");
        await journey.RoundsAsync();
        foreach (var cache in Caches)
        {
            (await host.KeysOfAsync(cache, MoveSide.InPlace)).Should().BeEmpty($"{cache} is on its standard keys");
        }

        await journey.RoundsAsync();
    }

    private static async Task MoveBackAsync(MovingCacheHost host, Journey journey)
    {
        journey.WritesMayClose = true;
        await host.SetStageAsync(2);
        await journey.AdvanceAsync("S1", "rev");
        await journey.RoundsAsync();
        await journey.AdvanceAsync("S3", "rev");
        journey.WritesMayClose = false;
        await journey.RoundsAsync();
        await host.WaitForCleanMoverPassAsync("rev");
        await journey.RoundsAsync();
        await journey.AdvanceAsync("S4", "rev");
        await journey.RoundsAsync();
        await journey.AdvanceAsync("S0", "none");
        await journey.RoundsAsync();
    }

    private static async Task SeedStillKeysAsync(MovingCacheHost host)
    {
        await host.FollowServerTimeAsync();
        foreach (var (key, index) in Still.Select((key, index) => (key, index)))
        {
            var fields = Enumerable.Range(0, index == 0 ? LargeHash : 3).ToDictionary(field => $"field{field}", field => (List<long>?)[field]);
            (await host.Cache.SetAsync(CacheKey.Verbatim(key), [index], TenDays, Ct)).Should().BeTrue();
            (await host.Texts.SetAsync(CacheKey.Verbatim(key), [index], TenDays, Ct)).Should().BeTrue();
            (await host.Rows(MovingCacheHost.RowsId).SetAsync(CacheKey.Verbatim(key), fields, TenDays, Ct)).Should().BeTrue();
            (await host.Rows(MovingCacheHost.KeptRowsId).SetAsync(CacheKey.Verbatim(key), fields, TenDays, Ct)).Should().BeTrue();
        }
    }

    private static async Task<Dictionary<string, (string[] Content, TimeSpan Life)>> SnapshotAsync(MovingCacheHost host)
    {
        var snapshot = new Dictionary<string, (string[] Content, TimeSpan Life)>();
        foreach (var (cache, key) in Caches.SelectMany(cache => Still.Select(key => (cache, key))))
        {
            var redisKey = host.KeyOf(cache, MoveSide.InPlace, key);
            string[] content = cache is MovingCacheHost.RowsId or MovingCacheHost.KeptRowsId
                ? [.. (await host.Db.HashGetAllAsync(redisKey).WaitAsync(Ct)).Select(entry => $"{entry.Name}={entry.Value}").Order(StringComparer.Ordinal)]
                : [(string)(await host.Db.StringGetAsync(redisKey).WaitAsync(Ct))!];
            snapshot.Add(redisKey, (content, (await host.Db.KeyTimeToLiveAsync(redisKey).WaitAsync(Ct))!.Value));
        }

        return snapshot;
    }

    /// <summary>One write: the fields it sets, the fields it removes, and whether it replaces the whole key.</summary>
    private sealed record Change(string[] Set, string[] Removed, bool Whole);

    /// <summary>The writers and readers of the group, each on a loop until the journey ends.</summary>
    private sealed class Journey
    {
        private static readonly TimeSpan AdmissionPoll = new KeyMoveOptions().AdmissionPoll;
        private readonly MovingCacheHost _host;
        private readonly List<Func<CancellationToken, Task>> _workers = [];
        private readonly TaskCompletionSource[] _rounds;
        private bool _stopped;

        public Journey(MovingCacheHost host)
        {
            _host = host;
            Add(new Subject(this, host, MovingCacheHost.CacheId, "busy", noOrigin: true, Hour), WriteTextAsync);
            Add(new Subject(this, host, MovingCacheHost.TextsId, "busy", noOrigin: false, Hour), WriteTextAsync);
            Add(new Subject(this, host, MovingCacheHost.RowsId, "busy", noOrigin: false, Hour), WriteOriginRowsAsync);
            Add(new Subject(this, host, MovingCacheHost.KeptRowsId, "short", noOrigin: true, Hour), (subject, _, token) => subject.ApplyAsync(ThreeFields, token));
            Add(new Subject(this, host, MovingCacheHost.KeptRowsId, "large", noOrigin: true, TenDays), WriteLargeHashAsync);
            Add(new Subject(this, host, MovingCacheHost.KeptRowsId, "rare", noOrigin: true, Hour), (subject, round, token) =>
                round % 10 == 0 ? subject.ApplyAsync(ThreeFields, token) : subject.AssertLastWriteAsync(token));
            _rounds = [.. _workers.Select(_ => NewRound())];
        }

        public IReadOnlyList<Func<CancellationToken, Task>> Workers => _workers;

        public List<Subject> Subjects { get; } = [];

        public ConcurrentQueue<string> Refused { get; } = new();

        /// <summary>Writes that answered false because the stage changed between their two steps, so their outcome is unknown.</summary>
        public ConcurrentQueue<string> Overtaken { get; } = new();

        public bool WritesMayClose { get; set => Volatile.Write(ref field, value); }

        public string Stage { get; private set; } = "S0 none";

        public bool Changing => Stage.StartsWith("to ", StringComparison.Ordinal);

        private static Change ThreeFields { get; } = new(["a", "b", "c"], [], Whole: true);

        public async Task AdvanceAsync(string target, string direction)
        {
            Stage = $"to {target} {direction}";
            await _host.AdvanceAsync(target, direction, DriverSteps);
            Stage = $"{target} {direction}";
        }

        /// <summary>Lets every worker finish three rounds, so at least two began in the stage of now. A write that waits for a stage looks again once fake time moves.</summary>
        public async Task RoundsAsync()
        {
            for (var i = 0; i < 3; i++)
            {
                var round = Task.WhenAll(_rounds.Select(worker => worker.Task)).WaitAsync(Ct);
                while (await Task.WhenAny(round, ReaderRoundsAsync(20)) != round)
                {
                    _host.Clock.Advance(AdmissionPoll);
                }

                await round;
            }
        }

        public void Stop() => Volatile.Write(ref _stopped, true);

        private static TaskCompletionSource NewRound() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static Task WriteTextAsync(Subject subject, int round, CancellationToken token) =>
            subject.ApplyAsync(round % 5 == 4 ? new Change([], [], Whole: true) : new Change([string.Empty], [], Whole: true), token);

        private static Task WriteLargeHashAsync(Subject subject, int round, CancellationToken token) =>
            subject.ApplyAsync(
                round == 0 ? new Change([.. Enumerable.Range(0, LargeHash).Select(field => $"field{field}")], [], Whole: true)
                : (round % 3) switch
                {
                    0 => new Change([], subject.OldestFields(2), Whole: false),
                    1 => new Change([$"field{LargeHash + round}"], [], Whole: false),
                    _ => new Change(subject.OldestFields(1), [], Whole: false),
                },
                token);

        private static Task WriteOriginRowsAsync(Subject subject, int round, CancellationToken token) =>
            subject.ApplyAsync(
                (round % 4) switch
                {
                    0 => ThreeFields,
                    1 => new Change(["d"], [], Whole: false),
                    2 => new Change(["a"], [], Whole: false),
                    _ => new Change([], ["b"], Whole: false),
                },
                token);

        private async Task ReaderRoundsAsync(int rounds)
        {
            for (var i = 0; i < rounds; i++)
            {
                await _rounds[1].Task.WaitAsync(Ct);
            }
        }

        private void Add(Subject subject, Func<Subject, int, CancellationToken, Task> write)
        {
            Subjects.Add(subject);
            AddWorker((round, token) => write(subject, round, token));
            AddWorker((round, token) => subject.AssertNotOlderAsync(batch: round % 2 == 1, token));
        }

        private void AddWorker(Func<int, CancellationToken, Task> round)
        {
            var index = _workers.Count;
            _workers.Add(async token =>
            {
                var next = 0;
                while (!Volatile.Read(ref _stopped))
                {
                    token.ThrowIfCancellationRequested();
                    await round(next++, token);
                    var finished = _rounds[index];
                    _rounds[index] = NewRound();
                    finished.SetResult();
                }
            });
        }
    }

    /// <summary>One key with one writer. Every value is the number of the write that stored it, so an old read shows as a lower number.</summary>
    private sealed class Subject(Journey journey, MovingCacheHost host, string cacheId, string key, bool noOrigin, TimeSpan life)
    {
        private readonly ConcurrentDictionary<string, long> _removals = new();
        private ImmutableDictionary<string, (long Write, bool Held)> _acknowledged = [];
        private long _lastWhole;
        private long _writes;

        public string CacheId => cacheId;

        public string Key => key;

        public bool Holds => _acknowledged.Values.Any(entry => entry.Held);

        private bool IsHash => cacheId is MovingCacheHost.RowsId or MovingCacheHost.KeptRowsId;

        private CacheKey CacheKey => CacheKey.Verbatim(key);

        public string[] OldestFields(int count) =>
            [.. _acknowledged.Where(field => field.Value.Held).OrderBy(field => field.Value.Write).ThenBy(field => field.Key, StringComparer.Ordinal).Take(count).Select(field => field.Key)];

        public async Task ApplyAsync(Change change, CancellationToken token)
        {
            var mayClose = journey.WritesMayClose;
            var (stage, changing) = (journey.Stage, journey.Changing);
            var write = Interlocked.Increment(ref _writes);
            Announce(change, write);
            var applied = Applied(change, write);
            await host.FollowServerTimeAsync();
            if (await TryWriteAsync(change, write, token))
            {
                Volatile.Write(ref _acknowledged, applied);
            }
            else
            {
                if (!mayClose && !journey.WritesMayClose)
                {
                    var overtaken = changing || journey.Changing || stage != journey.Stage;
                    (overtaken ? journey.Overtaken : journey.Refused).Enqueue($"{cacheId} {key} ({(changing ? stage : journey.Stage)})");
                }

                // The outcome of a write that was caught between its steps is unknown, so what it left is either of the two.
                var left = await ReadAsync(batch: false, token);
                if (Differences(applied, left).Length == 0)
                {
                    Volatile.Write(ref _acknowledged, applied);
                }
            }

            await AssertLastWriteAsync(token);
        }

        public async Task AssertLastWriteAsync(CancellationToken token) =>
            Differences(_acknowledged, await ReadAsync(batch: false, token)).Should().BeEmpty($"{cacheId} {key} has one writer, which reads what it wrote last ({journey.Stage})");

        public async Task AssertNotOlderAsync(bool batch, CancellationToken token)
        {
            var stage = journey.Stage;
            var floor = Volatile.Read(ref _acknowledged);
            var read = await ReadAsync(batch, token);
            floor.Where(field => read.TryGetValue(field.Key, out var value) ? value < field.Value.Write : field.Value.Held && !MayBeGone(field.Key, field.Value.Write))
                .Select(field => $"{field.Key}: {(read.TryGetValue(field.Key, out var value) ? value : "none")} after {field.Value}")
                .Take(5).Should().BeEmpty($"no read of {cacheId} {key} is older than the last acknowledged write ({stage} -> {journey.Stage})");
        }

        private static string[] Differences(ImmutableDictionary<string, (long Write, bool Held)> expected, IReadOnlyDictionary<string, long> read) =>
        [
            .. expected.Where(field => field.Value.Held ? !read.TryGetValue(field.Key, out var value) || value != field.Value.Write : read.ContainsKey(field.Key))
                .Select(field => $"{field.Key}: {(read.TryGetValue(field.Key, out var value) ? value : "none")} for {field.Value}")
                .Concat(read.Keys.Where(field => !expected.ContainsKey(field)).Select(field => $"{field}: unexpected"))
                .Take(5),
        ];

        // A whole overwrite may show a short miss in a cache with an origin; a delete and a field removal may always show one.
        private bool MayBeGone(string field, long floor) =>
            (_removals.TryGetValue(field, out var removal) && removal > floor) || (!noOrigin && Volatile.Read(ref _lastWhole) > floor);

        private void Announce(Change change, long write)
        {
            if (change.Whole)
            {
                Volatile.Write(ref _lastWhole, write);
            }

            foreach (var field in change.Whole ? _acknowledged.Keys.Except(change.Set) : change.Removed)
            {
                _removals[field] = write;
            }
        }

        private ImmutableDictionary<string, (long Write, bool Held)> Applied(Change change, long write)
        {
            var removed = change.Whole ? _acknowledged.Keys.Except(change.Set) : change.Removed;
            return _acknowledged
                .SetItems(removed.Select(field => KeyValuePair.Create(field, (write, false))))
                .SetItems(change.Set.Select(field => KeyValuePair.Create(field, (write, true))));
        }

        private async Task<bool> TryWriteAsync(Change change, long write, CancellationToken token)
        {
            try
            {
                return await WriteAsync(change, write, token);
            }
            catch (CacheUnavailableException)
            {
                return false;
            }
        }

        private async Task<bool> WriteAsync(Change change, long write, CancellationToken token)
        {
            if (!IsHash)
            {
                var texts = cacheId == MovingCacheHost.TextsId ? host.Texts : host.Cache;
                return change.Set.Length == 0 ? await texts.RemoveAsync(CacheKey, token) : await texts.SetAsync(CacheKey, [write], life, token);
            }

            var rows = host.Rows(cacheId);
            var options = new HashCacheEntryOptions(TimeToLive: life, SetOption: change.Whole ? HashCacheSetOption.KeyReplace : HashCacheSetOption.HashReplace);
            return change.Removed.Length > 0
                ? await rows.RemoveFieldsAsync(CacheKey, change.Removed, token)
                : await rows.SetAsync(CacheKey, change.Set.ToDictionary(field => field, _ => (List<long>?)[write]), options, token);
        }

        private async Task<IReadOnlyDictionary<string, long>> ReadAsync(bool batch, CancellationToken token)
        {
            if (IsHash)
            {
                return (await host.Rows(cacheId).GetAsync(CacheKey, token)).ToDictionary(field => field.Key, field => field.Value![0]);
            }

            var texts = cacheId == MovingCacheHost.TextsId ? host.Texts : host.Cache;
            var value = batch ? (await texts.GetAsync([CacheKey, CacheKey.Verbatim("absent")], token))[0].Value : await texts.GetAsync(CacheKey, token);
            return value is null ? ImmutableDictionary<string, long>.Empty : new Dictionary<string, long> { [string.Empty] = value[0] };
        }
    }
}
