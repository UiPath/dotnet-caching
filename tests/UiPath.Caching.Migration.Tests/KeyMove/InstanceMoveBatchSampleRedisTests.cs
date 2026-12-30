using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The batch read of an instance move where two copies answer: the scripts it sends, and the keys it leaves to the single read.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveBatchSampleRedisTests(TwoServerFixture fixture) : RouterTestBase
{
    private const string Many = "many";
    private const string Single = "single";
    private const string Neighbor = "neighbor";
    private const string Key = "x";

    [Theory]
    [InlineData(KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Copied, false)]
    [InlineData(KeyMoveStates.Copied, true)]
    public async Task A_batch_of_settled_keys_is_one_script_on_each_server_and_answers_as_its_single_reads(string stage, bool reverse)
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, scripts.Options);
        await rig.UseAsync(stage, reverse);
        string[] keys = [.. Enumerable.Range(0, 50).Select(i => $"k{i}")];
        await SetAsync(rig, keys[..45]);
        var node = Open(rig);
        scripts.Clear();

        var batch = await ReadAsync(node, keys);

        scripts.Src.Should().Equal(Many);
        scripts.Dst.Should().Equal(Many);
        batch[..45].Should().Equal(keys[..45].Select(key => new Item(key)));
        batch[45..].Should().OnlyContain(item => item == null);
        batch.Should().Equal(await Task.WhenAll(keys.Select(async key => await node.Cache.TryGetAsync(key, Ct))));
        scripts.Src.Count(sent => sent == Single).Should().Be(keys.Length);
    }

    [Fact]
    public async Task A_batch_with_a_loader_reads_with_one_script_on_each_server_and_stores_what_it_made()
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: scripts.Options);
        await rig.UseAsync(KeyMoveStates.Copied);
        string[] keys = [.. Enumerable.Range(0, 50).Select(i => $"k{i}")];
        await SetAsync(rig, keys[..45]);
        var node = Open(rig);
        scripts.Clear();
        string[] asked = [];

        var loaded = await LoadAsync(node, keys, states =>
        {
            asked = states;
            scripts.Src.Should().Equal(Many);
            scripts.Dst.Should().Equal(Many);
            return Task.CompletedTask;
        });

        asked.Should().Equal(keys[45..]);
        loaded.Should().Equal(keys.Select((key, i) => new Item(i < 45 ? key : "made " + key)));
        (await ReadAsync(node, keys)).Should().Equal(loaded);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_while_the_loader_runs_wins_over_the_late_fill(bool delete)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copied);
        var node = Open(rig);

        // Another node makes the change, so only the evidence of the batch read can refuse the fill.
        await LoadAsync(node, [Key, Neighbor], async _ =>
        {
            var written = delete ? await rig.Client.RemoveAsync(Key, Ct) : await rig.Client.SetAsync(Key, new Item("newer"), null, Ct);
            written.Outcome.Should().Be(WriteOutcome.Committed);
        });

        (await rig.Client.ReadAsync(Key, Ct)).Value.Should().Be(delete ? null : new Item("newer"));
        (await rig.Client.ReadAsync(Neighbor, Ct)).Value.Should().Be(new Item("made " + Neighbor));
    }

    // Each case starts from a key and a neighbor that were written once and settled: each side holds one token and witnesses the token of the other.
    [Theory]
    [InlineData("an effect without its witness", true, false)]
    [InlineData("a lost write", true, false)]
    [InlineData("a checkpoint token lost on one side", true, true)]
    [InlineData("a witness before its check", false, false)]
    [InlineData("a new checkpoint token without a witness", false, false)]
    public async Task Only_a_key_whose_copies_do_not_cover_each_other_is_read_alone(string evidence, bool keyAlone, bool neighborAlone)
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: scripts.Options);
        await rig.UseAsync(KeyMoveStates.Copied);
        await SetAsync(rig, Key, Neighbor);
        await ArrangeAsync(rig, evidence);
        var expected = new[] { await rig.Client.ReadAsync(Key, Ct), await rig.Client.ReadAsync(Neighbor, Ct) };
        scripts.Clear();

        var reads = await ((IPathClient<Item>)rig.Client).TryReadManyAsync([Key, Neighbor], Ct);

        reads!.Select(read => (read.Kind, read.Value)).Should().Equal(expected.Select(read => (read.Kind, read.Value)));
        scripts.Dst.Count(sent => sent == Many).Should().Be(1);
        scripts.AloneOnDst(rig, Key).Should().Be(keyAlone);
        scripts.AloneOnDst(rig, Neighbor).Should().Be(neighborAlone);
    }

    // The key has no evidence at all, and its first write lands between the two samples.
    [Fact]
    public async Task A_key_whose_first_write_falls_between_the_two_samples_is_read_alone()
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: scripts.Options);
        await rig.UseAsync(KeyMoveStates.Copied);
        await SetAsync(rig, Neighbor);
        scripts.Clear();
        scripts.BeforeDst = () => SetAsync(rig, Key);

        var reads = await ((IPathClient<Item>)rig.Client).TryReadManyAsync([Key, Neighbor], Ct);

        reads!.Select(read => read.Value).Should().Equal(new Item(Key), new Item(Neighbor));
        scripts.AloneOnDst(rig, Key).Should().BeTrue();
        scripts.AloneOnDst(rig, Neighbor).Should().BeFalse();
    }

    [Fact]
    public async Task A_key_of_another_type_leaves_every_key_of_its_call_to_the_single_read()
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: scripts.Options);
        await rig.UseAsync(KeyMoveStates.Copied);
        await SetAsync(rig, Neighbor);
        await rig.Raw(RecordSide.Dst).HashSetAsync(rig.Data(RecordSide.Dst, Key), "f", "v");
        scripts.Clear();

        var reads = await ((IPathClient<Item>)rig.Client).TryReadManyAsync([Key, Neighbor], Ct);

        reads!.Select(read => read.Kind).Should().Equal(ReadOutcome.Unavailable, ReadOutcome.Found);
        scripts.Dst.Count(sent => sent == Many).Should().Be(1);
        scripts.AloneOnDst(rig, Neighbor).Should().BeTrue();
    }

    [Fact]
    public async Task A_batch_under_an_identity_the_records_left_ends_in_the_catch_up_of_the_single_reads()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(KeyMoveStates.Copied);
        await SetAsync(rig, Key, Neighbor);
        rig.Runtime.Current = state with { Id = "left" };
        rig.Runtime.CatchingUp = () =>
        {
            rig.Runtime.Current = state;
            return Task.CompletedTask;
        };

        var reads = await ((IPathClient<Item>)rig.Client).TryReadManyAsync([Key, Neighbor], Ct);

        reads!.Select(read => read.Value).Should().Equal(new Item(Key), new Item(Neighbor));
        rig.Runtime.CatchUps.Should().BePositive();
    }

    [Fact]
    public async Task Without_scripts_a_batch_reads_its_keys_one_by_one()
    {
        var scripts = new Scripts();
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: scripts.Options with { Scripts = false });
        await rig.UseAsync(KeyMoveStates.Copied);
        await SetAsync(rig, Key, Neighbor);

        ((IPathClient<Item>)rig.Client).ReadsMany.Should().BeFalse();
        (await ReadAsync(Open(rig), [Key, Neighbor])).Should().Equal(new Item(Key), new Item(Neighbor));
        scripts.Dst.Should().BeEmpty();
    }

    private static async Task ArrangeAsync(InstanceMoveRig rig, string evidence)
    {
        var (src, dst) = (rig.Records(RecordSide.Src, Key), rig.Records(RecordSide.Dst, Key));
        var (onSrc, onDst) = (rig.Raw(RecordSide.Src), rig.Raw(RecordSide.Dst));
        var logical = rig.Kit.LibraryPrefix + Key;
        switch (evidence)
        {
            case "an effect without its witness":
                await onDst.SetAddAsync(dst.Effect.Tokens, "landed");
                await DigestAsync(onDst, dst.Effect.Tokens, dst.TokenDigest);
                break;
            case "a lost write":
                await onDst.KeyDeleteAsync([dst.Effect.Data, dst.Effect.Tokens, dst.TokenDigest]);
                break;
            case "a checkpoint token lost on one side":
                (await onDst.SetAddAsync(rig.Runtime.Witness.Keys(rig.Kit.Group, logical, RecordSide.Dst).Checkpoints.PeerWitnesses, "lost")).Should().BeTrue();
                break;
            case "a witness before its check":
                await onSrc.KeyDeleteAsync(src.Proven);
                await onDst.KeyDeleteAsync(dst.Proven);
                break;
            default:
                (await onSrc.SetAddAsync(rig.Runtime.Witness.Keys(rig.Kit.Group, logical, RecordSide.Src).Checkpoints.Tokens, "fresh")).Should().BeTrue();
                break;
        }
    }

    private static Task<RedisResult> DigestAsync(IDatabase db, RedisKey set, RedisKey digest) =>
        db.ScriptEvaluateAsync(MoveScripts.WitnessDigestLua + "rebuild_digest(KEYS[1], KEYS[2])", [set, digest]);

    private static async Task SetAsync(InstanceMoveRig rig, params string[] keys)
    {
        foreach (var key in keys)
        {
            (await rig.Client.SetAsync(key, new Item(key), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        }
    }

    private static async Task<Item?[]> ReadAsync(TestNode node, string[] keys) =>
        [.. (await node.Router.Get<Item>(node.CacheName).GetAsync([.. keys.Select(key => new CacheKey(key))], Ct)).Select(pair => pair.Value)];

    private static async Task<Item?[]> LoadAsync(TestNode node, string[] keys, Func<string[], Task> loading) =>
        [.. (await node.Router.Get<Item>(node.CacheName).GetOrAddAsync(
            [.. keys.Select(key => new KeyValuePair<CacheKey, string>(key, key))],
            async (states, _) =>
            {
                await loading(states);
                return [.. states.Select(state => new KeyValuePair<string, Item?>(state, new Item("made " + state)))];
            },
            TimeSpan.FromMinutes(5),
            Ct)).Select(pair => pair.Value)];

    // On the clock of the rig, which reads the deadline of a fill.
    private TestNode Open(InstanceMoveRig rig) => Own(TestNode.Create(Bus, rig.Kit.Time, Store, CacheName, localCap: TimeSpan.Zero, library: rig.Client));

    // The sample scripts each server was sent by the reads of the client.
    private sealed class Scripts
    {
        private readonly ConcurrentQueue<(string Kind, RedisKey[] Keys)> _src = [];
        private readonly ConcurrentQueue<(string Kind, RedisKey[] Keys)> _dst = [];
        private readonly TaskCompletionSource _sampled = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IEnumerable<string> Src => _src.Select(sent => sent.Kind);

        public IEnumerable<string> Dst => _dst.Select(sent => sent.Kind);

        // Runs after the source answered a batch and before the destination is asked.
        public Func<Task>? BeforeDst { get; set; }

        public InstanceMoveRig.RigOptions Options => new() { ReadsOnSrc = OnSrc, ReadsOnDst = OnDst };

        public bool AloneOnDst(InstanceMoveRig rig, string key) =>
            _dst.Any(sent => sent.Kind == Single && sent.Keys.Contains(rig.Data(RecordSide.Dst, key)));

        public void Clear()
        {
            _src.Clear();
            _dst.Clear();
        }

        private static bool Sampled(object?[] args, ConcurrentQueue<(string Kind, RedisKey[] Keys)> sent)
        {
            string? kind = (args.FirstOrDefault() as string) switch
            {
                MoveScripts.SampleWitnessManyScript => Many,
                MoveScripts.SampleWitnessScript => Single,
                _ => null,
            };
            if (kind is not null)
            {
                sent.Enqueue((kind, (RedisKey[])args[1]!));
            }

            return kind == Many;
        }

        private static Task<RedisResult> SendAsync(IDatabase database, object?[] args) =>
            database.ScriptEvaluateAsync((string)args[0]!, (RedisKey[]?)args[1], (RedisValue[]?)args[2], (CommandFlags)args[3]!);

        private IDatabase OnSrc(IDatabase database) => InterceptingProxy.Wrap(database, (_, args) =>
            Sampled(args, _src) && BeforeDst is not null ? SrcAsync(database, args) : InterceptingProxy.Proceed);

        private IDatabase OnDst(IDatabase database) => InterceptingProxy.Wrap(database, (_, args) =>
            Sampled(args, _dst) && BeforeDst is { } before ? DstAsync(database, args, before) : InterceptingProxy.Proceed);

        private async Task<RedisResult> SrcAsync(IDatabase database, object?[] args)
        {
            var answer = await SendAsync(database, args);
            _sampled.TrySetResult();
            return answer;
        }

        private async Task<RedisResult> DstAsync(IDatabase database, object?[] args, Func<Task> before)
        {
            await _sampled.Task.WaitAsync(Ct);
            await before();
            return await SendAsync(database, args);
        }
    }
}
