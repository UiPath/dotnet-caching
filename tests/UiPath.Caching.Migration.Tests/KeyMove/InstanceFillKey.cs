using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// One key of a string or a hash cache of the rig: its miss, its fill, its writes, and what each server holds of it. The key has no fence unless the test puts one.
internal sealed class InstanceFillKey(InstanceMoveRig rig, bool hash, string key = "m")
{
    private const string Field = "f";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Logical => rig.Kit.LibraryPrefix + key;

    // The states whose reads compare two copies, with the side of the fill.
    public static TheoryData<string, bool, bool> Stages(bool withHash = true)
    {
        var rows = new TheoryData<string, bool, bool>();
        foreach (var asHash in withHash ? new[] { false, true } : [false])
        {
            rows.Add(KeyMoveStates.Copying, false, asHash);
            rows.Add(KeyMoveStates.Copied, false, asHash);
            rows.Add(KeyMoveStates.Preparing, true, asHash);
            rows.Add(KeyMoveStates.Copying, true, asHash);
            rows.Add(KeyMoveStates.Copied, true, asHash);
        }

        return rows;
    }

    public static RecordSide SideOf(string stage, bool reverse) => reverse && stage != KeyMoveStates.Preparing ? RecordSide.Src : RecordSide.Dst;

    public static RecordSide Other(RecordSide side) => side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

    public InstanceKeyRecords On(RecordSide side) => rig.Records(side, key);

    public RedisKey Data(RecordSide side) => On(side).Effect.Data;

    public async Task<FillEvidence?> MissAsync()
    {
        if (hash)
        {
            var fields = await rig.HashClient.ReadAsync(key, null, Ct);
            fields.Kind.Should().Be(ReadOutcome.Absent);
            return fields.Evidence;
        }

        var read = await rig.Client.ReadAsync(key, Ct);
        read.Kind.Should().Be(ReadOutcome.Absent);
        return read.Evidence;
    }

    public async Task<string?> ReadAsync() => hash
        ? (await rig.HashClient.ReadAsync(key, null, Ct)).Fields?[Field]?.Name
        : (await rig.Client.ReadAsync(key, Ct)).Value?.Name;

    public async Task<Filled> FillAsync(FillEvidence? evidence, string value, DateTimeOffset? deadline = null, CancellationToken? token = null)
    {
        using var counted = new KeyMoveMeterRecorder("uipath.caching.keymove.fill_not_stored", rig.Kit.Group);
        if (hash)
        {
            var box = new HashFillBox<Item> { Evidence = evidence };
            var sent = await rig.HashClient.FillAsync(key, Of(value), Replace with { Deadline = deadline }, box, token ?? Ct);
            return new Filled(sent.Outcome, Reason(counted), box.Lost, box.Stored?[Field]?.Name);
        }

        var kept = new FillBox<Item> { Evidence = evidence };
        var result = await rig.Client.FillAsync(key, new Item(value), deadline, kept, token ?? Ct);
        var reason = Reason(counted);
        kept.NotStored.Should().Be(reason);
        return new Filled(result.Outcome, reason, kept.Lost, kept.Stored?.Name);
    }

    // The writer's own result of a fill, which names the reason a client does not.
    public Task<InstanceWriteResult> WriterFillAsync(FillEvidence evidence, string value) => rig.Runtime.Writer.FillCopiesAsync(
        new FillTarget(rig.Kit.Group, Logical, rig.Cache, rig.Runtime.Current!, evidence),
        value,
        hash ? new InstanceHashEffect(InstanceHashOp.Replace, [Field, value]) : null,
        MoveScripts.NoExpiry,
        Ct);

    public async Task SetAsync(string value) => (hash
        ? await rig.HashClient.SetAsync(key, Of(value), Replace, Ct)
        : await rig.Client.SetAsync(key, new Item(value), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

    public async Task RemoveAsync() => (hash ? await rig.HashClient.RemoveAsync(key, Ct) : await rig.Client.RemoveAsync(key, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

    // Deletes the key, then takes the proof of the token this left on the side away, as a writer leaves it that died between its effect and its witness. The digests stay right.
    public async Task<RedisValue> UnprovenAsync(RecordSide side)
    {
        var before = await TokensAsync(side);
        await RemoveAsync();
        var token = (await TokensAsync(side)).Except(before).Single();
        (await rig.Runtime.Witness.RetirePeerWitnessesAsync(rig.Kit.Group, Logical, side, rig.Runtime.Current!.Id, [token], Ct)).Should().BeTrue();
        (await rig.Raw(side).SetRemoveAsync(On(side).Proven, token)).Should().BeTrue();
        return token;
    }

    public Task<RedisValue[]> TokensAsync(RecordSide side) => rig.Raw(side).SetMembersAsync(On(side).Effect.Tokens);

    public Task<RedisValue[]> ProvenAsync(RecordSide side) => rig.Raw(side).SetMembersAsync(On(side).Proven);

    // The witnesses the peer of a side holds of that side's tokens.
    public Task<RedisValue[]> WitnessesAsync(RecordSide side) => rig.Raw(Other(side)).SetMembersAsync(On(Other(side)).PeerWitnesses);

    // Each set of the key has as many members as its digest counts. A server without scripts keeps no digest.
    public async Task ShouldDigestAsync()
    {
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var records = On(side);
            foreach (var (set, digest) in new[] { (records.Effect.Tokens, records.TokenDigest), (records.PeerWitnesses, records.PeerDigest) })
            {
                var count = await rig.Raw(side).HashGetAsync(digest, "n");
                if (!count.IsNull)
                {
                    ((long)count).Should().Be(await rig.Raw(side).SetLengthAsync(set), "the digest of {0} counts its members", set);
                }
            }
        }
    }

    // What a server holds under the data key, whatever the move says about it.
    public async Task<string?> HeldAsync(RecordSide side) => hash
        ? await rig.Raw(side).HashGetAsync(Data(side), Field)
        : await rig.Raw(side).StringGetAsync(Data(side));

    // A value that no write of the move left, as an old one on the source.
    public async Task PutAsync(RecordSide side, string value)
    {
        if (hash)
        {
            await rig.Raw(side).HashSetAsync(Data(side), [new HashEntry(Field, value), new HashEntry(KnownFieldNames.VersionKey, 1)]);
            return;
        }

        await rig.Raw(side).StringSetAsync(Data(side), value);
    }

    // The key as a replica of the side has it now. Restoring it later is a failover to that replica.
    public async Task<Func<Task>> ImageAsync(RecordSide side)
    {
        var records = On(side);
        var db = rig.Raw(side);
        RedisKey[] keys = [records.Effect.Data, records.Effect.Tokens, records.TokenDigest, records.PeerWitnesses, records.PeerDigest, records.Proven, records.Effect.Marker, records.Effect.Fence];
        var held = new List<(RedisKey Key, byte[] Value)>();
        foreach (var name in keys)
        {
            if (await db.KeyDumpAsync(name) is { } dump)
            {
                held.Add((name, dump));
            }
        }

        return async () =>
        {
            await db.KeyDeleteAsync(keys);
            foreach (var (name, value) in held)
            {
                await db.KeyRestoreAsync(name, value);
            }
        };
    }

    private static string? Reason(KeyMoveMeterRecorder counted) => counted.Measured.Count == 0 ? null : counted.Measured.Should().ContainSingle().Which.Tags["reason"];

    private static Dictionary<string, Item?> Of(string value) => new() { [Field] = new Item(value) };

    internal readonly record struct Filled(WriteOutcome Outcome, string? Reason, bool Lost, string? Winner);
}
