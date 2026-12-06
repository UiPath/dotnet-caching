using StackExchange.Redis;
using UiPath.Caching.Redis;
using static UiPath.Caching.Tests.Redis.EntryFrameReadIntegrationTests;

namespace UiPath.Caching.Tests.Redis;

// The FrameClock option: Server keeps the anchored read (a read script or a GET and PTTL transaction), Client reads with one GET and
// judges a frame by its own expiration on this node's clock. Frames are written raw and only the fake clock moves, so the key's TTL
// on the server stays long in every test; a test that needs the key to be near its end cuts the TTL by hand.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class FrameClockOptionIntegrationTests(RedisContainerFixture fixture)
{
    private const string Stored = "A";
    private const string Generated = "generated";
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed();
    private static readonly Scripts[] ScriptModes = [Scripts.Off, Scripts.On];
    private static readonly bool[] PolicyChoices = [true, false];
    private static readonly TimeSpan KeyTtl = FrameHarness.Window + FrameHarness.Long;
    private static readonly TimeSpan ReplicaGuard = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan FencedGrace = TimeSpan.FromSeconds(30);

    public enum Probe
    {
        Get,
        GetOrAdd,
        GetOrAddWithExpiration,
        FencedGetOrAdd,
    }

    public enum Held
    {
        Missing,
        PlainValue,
        FrameWithoutWindow,
        Tombstone,
        NeverEndingWindowedFrame,
    }

    public static TheoryData<Scripts, Probe, bool> ServerReads => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() from w in PolicyChoices select (s, p, w)];

    public static TheoryData<Scripts, Probe, bool> ClientReads => ServerReads;

    public static TheoryData<Scripts, Probe> ReplicaReads => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() select (s, p)];

    public static TheoryData<Scripts, Probe, Held> HeldValues => [.. from s in ScriptModes from p in Enum.GetValues<Probe>() from k in Enum.GetValues<Held>() select (s, p, k)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public void The_default_is_the_server_clock() => new RedisCacheOptions().FrameClock.Should().Be(FrameClock.Server);

    [Theory]
    [MemberData(nameof(ClientReads))]
    public async Task Client_reads_a_framed_value_with_one_GET(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, windowedPolicy);
        var sent = h.Log.Take();

        got.Should().Be(Stored);
        sent.Select(c => c.Command).Should().Equal("GET");
        sent.Should().OnlyContain(c => c.Flags.HasFlag(CommandFlags.DemandMaster), "a Client read is the primary's alone");
    }

    [Theory]
    [MemberData(nameof(ClientReads))]
    public async Task Client_reads_a_frame_past_its_own_expiration_on_the_client_clock_as_a_miss(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        (await ReadAsync(h, probe, key, windowedPolicy)).Should().Be(Stored);

        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();
        var got = await ReadAsync(h, probe, key, windowedPolicy);

        got.Should().Be(Missed(probe));
        h.TakeLog().Should().Equal(ReadLog(probe, true, scripts));
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task Client_does_not_see_the_TTL_the_key_was_cut_to(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);
        h.ClearLog();

        var got = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        got.Should().Be(Stored, "inside the window the server would end the frame, but the client judges by the frame alone");
        h.TakeLog().Should().Equal("GET");
    }

    [Theory]
    [MemberData(nameof(HeldValues))]
    public async Task Client_answers_each_kind_of_stored_value_with_one_GET(Scripts scripts, Probe probe, Held held)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Client, probe));
        var (key, raw) = await h.KeyAsync();
        await StoreHeldAsync(h, raw, held);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, true);

        got.Should().Be(Expected(probe, held));
        h.TakeLog().Should().Equal(ReadLog(probe, held is Held.Tombstone or Held.NeverEndingWindowedFrame, scripts));
    }

    [Fact]
    public async Task Client_serves_a_finite_frame_on_a_key_without_a_TTL_until_the_frame_ends()
    {
        await using var h = await FrameHarness.StartAsync(fixture, Scripts.Off, o => Configure(o, FrameClock.Client));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        (await h.Db.KeyPersistAsync(raw)).Should().BeTrue();

        var before = await h.Redis.GetAsync<string>(key, Windowed, Ct);
        h.Time.Advance(FrameHarness.Passed);
        var after = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        before.Should().Be(Stored, "the server would miss a windowed frame on a key without a TTL, the client judges by the frame alone");
        after.Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(ReplicaReads))]
    public async Task Client_with_replica_reads_asks_the_primary_for_the_TTL_of_a_windowed_frame(Scripts scripts, Probe probe)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o =>
        {
            Configure(o, FrameClock.Client, probe);
            o.ReadFrom = RedisReadFrom.Replica;
        });
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);
        h.Time.Advance(ReplicaGuard);
        h.ClearLog();

        var got = await ReadAsync(h, probe, key, true);

        got.Should().Be(Missed(probe), "a read that may go to a replica is judged by the primary's TTL, as the server clock does");
        AnchoredLog(h.TakeLog(), scripts, true);
    }

    [Theory]
    [MemberData(nameof(ServerReads))]
    public async Task Server_keeps_the_anchored_read_and_its_results(Scripts scripts, Probe probe, bool windowedPolicy)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server, probe));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        h.ClearLog();

        var hit = await ReadAsync(h, probe, key, windowedPolicy);
        var hitLog = h.TakeLog();
        h.Time.Advance(FrameHarness.Passed);
        h.ClearLog();
        var miss = await ReadAsync(h, probe, key, windowedPolicy);
        var missLog = h.TakeLog();

        hit.Should().Be(Stored);
        miss.Should().Be(Missed(probe));
        AnchoredLog(hitLog, scripts, windowedPolicy);
        AnchoredLog(missLog.Take(hitLog.Count).ToList(), scripts, windowedPolicy);
    }

    [Theory]
    [InlineData(Scripts.Off)]
    [InlineData(Scripts.On)]
    public async Task Server_ends_a_frame_when_its_key_is_cut_inside_the_window(Scripts scripts)
    {
        await using var h = await FrameHarness.StartAsync(fixture, scripts, o => Configure(o, FrameClock.Server));
        var (key, raw) = await h.KeyAsync();
        await h.StoreFrameAsync(raw, Stored, FrameHarness.Life, KeyTtl);
        await h.LeaveServerAsync(raw, FrameHarness.Left);

        var got = await h.Redis.GetAsync<string>(key, Windowed, Ct);

        got.Should().BeNull();
    }

    // A plain value and a frame without a window are served; the rest is a miss, which a get-or-add fills.
    private static string? Expected(Probe probe, Held held)
    {
        if (held is Held.PlainValue or Held.FrameWithoutWindow)
        {
            return Stored;
        }

        return Missed(probe);
    }

    private static async Task StoreHeldAsync(FrameHarness h, RedisKey raw, Held held)
    {
        var inner = ((IByteCodecCache)h.Redis).Encode(Stored, null);
        switch (held)
        {
            case Held.Missing:
                (await h.Db.KeyDeleteAsync(raw)).Should().BeTrue();
                break;
            case Held.PlainValue:
                await h.StorePlainAsync(raw, Stored, KeyTtl);
                break;
            case Held.FrameWithoutWindow:
                (await h.Db.StringSetAsync(raw, EntryFrame.Write(inner, DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("\"e\"", null)), KeyTtl)).Should().BeTrue();
                break;
            case Held.Tombstone:
                (await h.Db.StringSetAsync(raw, TombstoneValue.Create(30_000), KeyTtl)).Should().BeTrue();
                break;
            default:
                (await h.Db.StringSetAsync(raw, EntryFrame.Write(inner, DateTimeOffset.MaxValue, FrameHarness.Window, null))).Should().BeTrue();
                break;
        }
    }

    // Frames are read on a node that has the option on, and a frame is read as one with a window only under a policy that gives it one.
    // The fenced probe fills behind a tombstone fence, which a plain miss does not.
    private static void Configure(RedisCacheOptions options, FrameClock clock, Probe? probe = null)
    {
        options.EntryMetadataEnabled = true;
        options.FormatNegotiation.Mode = FormatNegotiationMode.Force;
        options.FrameClock = clock;
        if (probe == Probe.FencedGetOrAdd)
        {
            options.RemoveTombstone = FencedGrace;
        }
    }

    // The one GET of a Client read. A miss over a key that holds a value goes on, behind a tombstone fence, with the fill's own commands, which the server's clock judges; without scripts they are visible in the log.
    private static string[] ReadLog(Probe probe, bool fillReadsTheKey, Scripts scripts) =>
        probe == Probe.FencedGetOrAdd && fillReadsTheKey && scripts == Scripts.Off ? ["GET", "MULTI", "GET", "PTTL", "EXEC", "MULTI", "EXEC"] : ["GET"];

    // What a read answers when it finds nothing to serve: a read has nothing, a get-or-add generates.
    private static string? Missed(Probe probe) => probe == Probe.Get ? null : Generated;

    private static async Task<string?> ReadAsync(FrameHarness h, Probe probe, CacheKey key, bool windowedPolicy)
    {
        var policy = windowedPolicy ? Windowed : null;
        return probe switch
        {
            Probe.Get => await h.Redis.GetAsync<string>(key, policy, Ct),
            Probe.GetOrAddWithExpiration => await h.Redis.GetOrAddWithExpirationAsync<string>(key, _ => Task.FromResult(new GeneratedValue<string>(Generated)), policy, Ct),
            _ => await h.Redis.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>(Generated), policy, Ct),
        };
    }

    // With a window the first read is the anchored one. Without it a GET comes first and a frame with a window is read again, anchored.
    private static void AnchoredLog(List<string> log, Scripts scripts, bool windowedPolicy)
    {
        var anchored = scripts == Scripts.On ? new[] { "EVAL_RO" } : ["MULTI", "GET", "PTTL", "EXEC"];
        var actual = log.Select(c => c is "EVALSHA_RO" ? "EVAL_RO" : c).ToList();
        actual.Take(windowedPolicy ? anchored.Length : anchored.Length + 1).Should().Equal(windowedPolicy ? anchored : ["GET", .. anchored]);
    }
}
