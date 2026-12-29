using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashSideTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Reads_and_key_probes_use_the_side_selected_by_the_stage()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "legacy", "standard");
        await move.SetStateAsync("S1", nPop: 0);
        await move.Source.HashSetAsync(move.Kit.L("legacy"), "from", "L");
        await move.Kit.Db.HashSetAsync(move.Kit.L("legacy"), "from", "wrong-side");
        await move.Kit.Db.HashSetAsync(move.Kit.N("standard"), "from", "N");
        await move.Source.KeyExpireAsync(move.Kit.L("legacy"), TimeSpan.FromMinutes(10));

        (await move.Client.ReadAsync("legacy", null, Ct)).Fields!["from"].Should().Be(new Item("L"));
        (await move.Client.ContainsAsync("legacy", Ct)).Should().BeTrue();
        (await move.Client.ExpireTimeAsync("legacy", Ct)).Should().NotBeNull();

        await move.SetStateAsync("S4");
        (await move.Client.ReadAsync("standard", null, Ct)).Fields!["from"].Should().Be(new Item("N"));
        (await move.Client.ReadAsync("legacy", null, Ct)).Fields!["from"].Should().Be(new Item("L"));

        await move.SetStateAsync("S5");
        move.SourceAvailable = false;
        (await move.Client.ContainsAsync("standard", Ct)).Should().BeTrue();
        (await move.Client.ContainsAsync("legacy", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_missing_source_view_does_not_read_L_from_the_destination()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync("S1", nPop: 0);
        await move.Kit.Db.HashSetAsync(move.Kit.L("k"), "from", "wrong-side");
        move.SourceAvailable = false;

        (await move.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
    }

    [Fact]
    public async Task A_preparing_miss_checks_the_identity_on_the_source()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", noOrigin: true);
        await move.SetStateAsync("S1", nPop: 0);
        await move.Kit.Db.HashSetAsync(move.Kit.Control("k"), "id", "other-identity");

        (await move.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task Promotion_uses_the_receiving_side_for_the_fence_and_the_sending_side_for_compare_delete(bool scripts, bool reverse)
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", scripts: scripts);
        await move.SetStateAsync("S3", direction: reverse ? "rev" : "fwd");
        var l = move.Kit.L("k");
        var n = move.Kit.N("k");
        var (sender, origin, receiver, target) = reverse ? (move.Kit.Db, n, move.Source, l) : (move.Source, l, move.Kit.Db, n);
        await sender.HashSetAsync(origin, "from", "authoritative");

        var read = await move.Client.ReadAsync("k", null, Ct);
        read.Kind.Should().Be(ReadOutcome.Found);
        read.Fields!["from"].Should().Be(new Item("authoritative"));
        (await receiver.HashGetAsync(target, "from")).Should().Be((RedisValue)"authoritative");
        (await sender.KeyExistsAsync(origin)).Should().BeFalse();
        (await sender.KeyExistsAsync(target)).Should().BeFalse();
        var fence = reverse ? move.SourceData.Names.ReverseFence(target) : move.Kit.Names.ForwardFence(target);
        (await receiver.KeyExistsAsync(fence)).Should().BeTrue();
        (await sender.KeyExistsAsync(fence)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_merge_finishes_a_move_that_ended_before_its_delete_on_the_server_of_L(bool scripts)
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", scripts: scripts, noOrigin: true);
        await move.SetStateAsync("S3");
        await move.Source.HashSetAsync(move.Kit.L("k"), "from", "L");
        move.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.CompareDelete ? throw new OperationCanceledException() : Task.CompletedTask;
        var reading = async () => await move.Client.ReadAsync("k", null, Ct);
        await reading.Should().ThrowAsync<OperationCanceledException>();
        move.Kit.Schedule.Hook = null;
        (await move.Source.KeyExistsAsync(move.Kit.L("k"))).Should().BeTrue();

        (await move.Client.SetAsync("k", KeyMoveHashKit.Items(("more", "1")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await move.Source.KeyExistsAsync(move.Kit.L("k"))).Should().BeFalse();
        (await move.Client.ReadAsync("k", null, Ct)).Fields.Should().BeEquivalentTo(KeyMoveHashKit.Items(("from", "L"), ("more", "1")));
    }

    [Fact]
    public async Task A_source_connection_event_between_capture_and_snapshot_abandons_forward_promotion()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync("S3");
        await move.Source.HashSetAsync(move.Kit.L("k"), "from", "L");
        move.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.ReadSource)
            {
                move.SourceConnectionChanged();
            }

            return Task.CompletedTask;
        };

        var read = await move.Client.ReadAsync("k", null, Ct);

        read.Kind.Should().Be(ReadOutcome.Found);
        read.Fields!["from"].Should().Be(new Item("L"));
        read.Uncached.Should().BeTrue();
        (await move.Kit.Db.KeyExistsAsync(move.Kit.N("k"))).Should().BeFalse();
        (await move.Source.KeyExistsAsync(move.Kit.L("k"))).Should().BeTrue();
    }

    [Fact]
    public async Task The_mover_probes_L_and_checks_the_destination_type_on_N()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync("S3");
        var l = move.Kit.L("k");
        var n = move.Kit.N("k");
        await move.Source.HashSetAsync(l, "from", "L");
        await move.Source.StringSetAsync(n, "other-instance");

        var probe = await move.Client.Promotion.ProbeAsync("k", TimeSpan.Zero, decode: true, Ct);
        probe.Class.Should().Be(DryRunClasses.Movable);

        var request = new HashPromotion<Item>.MoveRequest(move.Kit.Id, TimeSpan.Zero, AlwaysOwned.Instance);
        (await move.Client.Promotion.PromoteForMoverAsync("k", request, Ct)).Status.Should().Be(HashPromotionStatus.Complete);
        (await move.Kit.Db.HashGetAsync(n, "from")).Should().Be((RedisValue)"L");
        (await move.Source.KeyExistsAsync(l)).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Writes_and_field_deletes_go_to_their_own_server_in_both_directions(bool reverse)
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync("S1", nPop: 0, direction: reverse ? "rev" : "fwd");
        var (db, key) = reverse ? (move.Kit.Db, move.Kit.N("k")) : (move.Source, move.Kit.L("k"));
        var fields = KeyMoveHashKit.Items(("keep", "value"), ("delete", "value"));

        (await move.Client.SetAsync("k", fields, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await db.HashGetAsync(key, "keep")).Should().Be((RedisValue)"value");

        await move.SetStateAsync("S3", direction: reverse ? "rev" : "fwd");
        var (otherDb, otherKey) = reverse ? (move.Source, move.Kit.L("k")) : (move.Kit.Db, move.Kit.N("k"));
        await otherDb.HashSetAsync(otherKey, [new HashEntry("keep", "value"), new HashEntry("delete", "value")]);
        (await move.Client.RemoveFieldsAsync("k", ["delete"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await db.HashExistsAsync(key, "delete")).Should().BeFalse();
        (await otherDb.HashExistsAsync(otherKey, "delete")).Should().BeFalse();

        (await move.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await db.KeyExistsAsync(key)).Should().BeFalse();
        (await otherDb.KeyExistsAsync(otherKey)).Should().BeFalse();
    }

    [Theory]
    [InlineData("S1", "fwd", true)]
    [InlineData("S3", "fwd", false)]
    [InlineData("S3", "rev", true)]
    public async Task Fill_stages_and_reads_a_winning_hash_on_the_receiving_side(string state, string direction, bool inPlace)
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync(state, nPop: 0, direction: direction);
        var (db, key) = inPlace ? (move.Source, move.Kit.L("k")) : (move.Kit.Db, move.Kit.N("k"));
        var options = new HashWriteOptions(HashCacheSetOption.KeyReplace, null);

        (await move.Client.FillAsync("k", KeyMoveHashKit.Items(("won", "1")), options, null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await db.HashGetAsync(key, "won")).Should().Be((RedisValue)"1");

        var lost = new HashFillBox<Item>();
        (await move.Client.FillAsync("k", KeyMoveHashKit.Items(("lost", "2")), options, lost, Ct)).Outcome.Should().Be(WriteOutcome.NotSent);
        lost.Stored!["won"].Should().Be(new Item("1"));
    }

    [Theory]
    [InlineData("S1", "fwd")]
    [InlineData("S1", "rev")]
    [InlineData("S4", "rev")]
    public async Task Refresh_uses_the_view_of_the_hash_even_when_it_is_the_fallback(string state, string direction)
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k");
        await move.SetStateAsync(state, nPop: 0, direction: direction);
        var (db, key) = state == "S4" ? (move.Kit.Db, move.Kit.N("k")) : (move.Source, move.Kit.L("k"));
        await db.HashSetAsync(key, "from", "stored");
        var deadline = move.Kit.Clock.GetUtcNow().AddMinutes(10);

        (await move.Client.RefreshAsync("k", CacheExpiry.At(deadline), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        // In copied-back the hash is moved back first.
        await RedisFixture.AssertExpiryAsync(move.Source, move.Kit.L("k"), deadline);
    }

    [Fact]
    public async Task A_marked_write_retries_the_L_delete_and_unmarks_on_N()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", noOrigin: true);
        await move.SetStateAsync("S3");
        var l = move.Kit.L("k");
        var n = move.Kit.N("k");
        await move.Source.HashSetAsync(l, "older", "1");
        move.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.SourceDelete)
            {
                move.SourceAvailable = false;
            }

            return Task.CompletedTask;
        };

        (await move.Client.SetAsync("k", KeyMoveHashKit.Items(("newer", "2")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await move.Kit.Db.HashGetAsync(n, "newer")).Should().Be((RedisValue)"2");
        (await move.Source.HashGetAsync(l, "older")).Should().Be((RedisValue)"1");
        (await move.MarkerAsync("k")).Should().NotBeNull();

        move.Kit.Schedule.Hook = null;
        move.SourceAvailable = true;
        move.Kit.Time.Advance(move.Client.Parts.Options.RetryInitial);
        await move.Client.Retries.RunDueAsync();
        await move.Client.Unmarks.RunDueAsync(all: true);

        (await move.Source.KeyExistsAsync(l)).Should().BeFalse();
        (await move.MarkerAsync("k")).Should().BeNull();
    }

    [Fact]
    public async Task A_delete_retries_the_destination_step_until_it_can_remove_the_source_marker()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", noOrigin: true);
        await move.SetStateAsync("S3");
        var l = move.Kit.L("k");
        var n = move.Kit.N("k");
        var marker = $"{move.Kit.Id}|nonce";
        await move.Source.HashSetAsync(l, "older", "1");
        await move.Kit.Db.HashSetAsync(n, "newer", "2");
        await move.Kit.Db.StringSetAsync(move.Kit.Names.ForwardFence(n), "previous-write");
        await move.Kit.Db.HashSetAsync(move.Kit.Control("k"), move.MarkerField("k"), marker);
        move.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.Bump)
            {
                move.SourceAvailable = false;
            }

            return Task.CompletedTask;
        };

        (await move.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await move.Source.KeyExistsAsync(l)).Should().BeFalse();
        (await move.Kit.Db.HashGetAsync(n, "newer")).Should().Be((RedisValue)"2");
        (await move.MarkerAsync("k")).Should().Be(marker);

        move.Kit.Schedule.Hook = null;
        var retry = move.Client.Parts.Options.RetryInitial;
        move.Kit.Time.Advance(retry);
        await move.Client.Retries.RunDueAsync();
        move.Client.InFlightKeys.Should().ContainSingle().Which.Should().Be("k");
        (await move.Kit.Db.HashGetAsync(n, "newer")).Should().Be((RedisValue)"2");
        (await move.MarkerAsync("k")).Should().Be(marker);

        move.SourceAvailable = true;
        move.Kit.Time.Advance(retry * 2);
        await move.Client.Retries.RunDueAsync();
        move.Client.InFlightKeys.Should().BeEmpty();
        (await move.Kit.Db.KeyExistsAsync(n)).Should().BeFalse();
        (await move.MarkerAsync("k")).Should().BeNull();
    }

    [Fact]
    public async Task A_live_marker_deletes_L_and_is_removed_from_the_destination_record()
    {
        await using var move = await SplitHash.CreateAsync(fixture, "k", noOrigin: true);
        await move.SetStateAsync("S3");
        await move.Source.HashSetAsync(move.Kit.L("k"), "older", "1");
        await move.Kit.Db.HashSetAsync(move.Kit.Control("k"), move.MarkerField("k"), $"{move.Kit.Id}|nonce");

        (await move.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await move.Source.KeyExistsAsync(move.Kit.L("k"))).Should().BeFalse();
        (await move.MarkerAsync("k")).Should().BeNull();
    }

    private sealed class SplitHash : IAsyncDisposable
    {
        private readonly KeyMoveHashKit _owner;
        private readonly ConnectionMultiplexer? _sourceConnection;
        private readonly IDatabase _rawSource;
        private readonly string[] _keys;
        private long _sourceEvents;

        private SplitHash(KeyMoveHashKit owner, ConnectionMultiplexer? sourceConnection, string[] keys, bool scripts)
        {
            _owner = owner;
            _sourceConnection = sourceConnection;
            _keys = keys;
            _rawSource = sourceConnection?.GetDatabase() ?? Kit.Mux.GetDatabase(1);
            var names = new MoveKeyNames("legacy:", $"src{Kit.Unique}:", cluster: false);
            Source = _rawSource.WithKeyPrefix(names.ConnectorPrefix);
            var commands = new MoveScripts(Source, scripts, RedisFixture.GetPrimaryVersion(sourceConnection ?? Kit.Mux));
            SourceData = new KeyMoveData(Source, commands, names, () => _sourceEvents, () => SourceAvailable);
            Client = new KeyMoveHashClient<Item>(owner.Client.Parts with { SourceData = () => SourceAvailable ? SourceData : null });
        }

        public KeyMoveKit Kit => _owner.Kit;

        public IDatabase Source { get; }

        public KeyMoveData SourceData { get; }

        public KeyMoveHashClient<Item> Client { get; }

        public bool SourceAvailable { get; set; } = true;

        public static async Task<SplitHash> CreateAsync(RedisFixture fixture, string key, string? other = null, bool scripts = true, bool noOrigin = false)
        {
            var owner = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: noOrigin);
            ConnectionMultiplexer? sourceConnection = null;
            try
            {
                var endpoint = Environment.GetEnvironmentVariable("REDIS_HASH_MOVE_SOURCE");
                if (!string.IsNullOrEmpty(endpoint))
                {
                    sourceConnection = await ConnectionMultiplexer.ConnectAsync(endpoint);
                }

                return new SplitHash(owner, sourceConnection, other is null ? [key] : [key, other], scripts);
            }
            catch
            {
                if (sourceConnection is not null)
                {
                    await sourceConnection.DisposeAsync();
                }

                await owner.DisposeAsync();
                throw;
            }
        }

        public void SourceConnectionChanged() => _sourceEvents++;

        public string MarkerField(string key) => SourceData.Names.MarkerField(Kit.L(key));

        public async Task<string?> MarkerAsync(string key) => await Kit.Db.HashGetAsync(Kit.Control(key), MarkerField(key));

        public async Task SetStateAsync(string state, int nPop = 1, string direction = "fwd")
        {
            await Kit.SetStateAsync(state, nPop, direction: direction);
            foreach (var key in _keys)
            {
                var control = SourceData.Names.ControlFor(Kit.Group, Kit.L(key));
                await SourceData.Scripts.ControlSyncAsync(control, Kit.CurrentRecord());
            }

            await Kit.AdvanceRecordsAsync(_keys[0], Kit.Ep, Kit.Id);
        }

        public async ValueTask DisposeAsync()
        {
            Client.Dispose();
            try
            {
                foreach (var server in (_sourceConnection ?? Kit.Mux).GetServers().Where(server => !server.IsReplica))
                {
                    var keys = server.Keys(_rawSource.Database, pattern: $"*{Kit.Unique}*").ToArray();
                    if (keys.Length > 0)
                    {
                        await _rawSource.KeyDeleteAsync(keys);
                    }
                }
            }
            finally
            {
                if (_sourceConnection is not null)
                {
                    await _sourceConnection.DisposeAsync();
                }

                await _owner.DisposeAsync();
            }
        }
    }
}
