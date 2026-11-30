using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

public sealed partial class EntryFrameKeyCommandIntegrationTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_result_call_that_joined_a_probe_hit_on_a_windowed_frame_reports_no_expiration(bool metadata)
    {
        var node = await NodeAsync(metadata: metadata);
        var (key, _, raw) = await SeedAsync(node);
        await StoreFrameAsync(node, raw, "stored", TimeSpan.FromSeconds(30));
        _rig.Log.Take();

        var result = await JoinedAsync(node, key, Windowed);

        result.Value.Should().Be("stored");
        result.WasGenerated.Should().BeFalse();
        result.Expiration.Should().BeNull();
        // The shared read alone: one anchored read of the master, nothing after it.
        _rig.Log.Take().Select(c => c.Command).Should().Equal(metadata ? ["MULTI", "GET", "PTTL", "EXEC"] : ["GET", "MULTI", "GET", "PTTL", "EXEC"]);
    }

    [Theory]
    [MemberData(nameof(Races))]
    public async Task A_joined_result_call_never_pairs_its_value_with_another_values_deadline(Race race, bool scripts)
    {
        var node = await NodeAsync(scripts);
        var (key, _, raw) = await SeedAsync(node);
        var ten = Long * 10;
        var firstWindowed = race is Race.WindowedToPlain or Race.WindowedToWindowed;
        if (firstWindowed)
        {
            await StoreFrameAsync(node, raw, "first", TimeSpan.FromSeconds(30));
        }
        else
        {
            await StorePlainAsync(node, raw, "first", Long);
        }

        async Task Replace()
        {
            switch (race)
            {
                case Race.WindowedToPlain or Race.PlainToPlain:
                    await StorePlainAsync(node, raw, "second", ten);
                    break;
                case Race.PlainToWindowed or Race.WindowedToWindowed:
                    await StoreFrameAsync(node, raw, "second", ten);
                    break;
                default:
                    await Db.KeyDeleteAsync(raw);
                    break;
            }
        }

        var done = false;
        if (firstWindowed)
        {
            // The windowed probe is the anchored read: rewrite the key when its reply has arrived.
            node.Redis.AfterAnchoredRead = () =>
            {
                node.Redis.AfterAnchoredRead = null;
                done = true;
                return Replace();
            };
        }
        else
        {
            // The plain probe is no anchored read: rewrite the key when the attribution's read is about to be sent.
            node.Redis.BeforeAnchoredRead = () =>
            {
                node.Redis.BeforeAnchoredRead = null;
                done = true;
                return Replace();
            };
        }

        var result = await JoinedAsync(node, key, firstWindowed ? Windowed : null);

        done.Should().BeTrue();
        result.Value.Should().Be("first");
        if (race == Race.PlainToPlain)
        {
            AssertLiveExpiration(result.Expiration, Now + ten + Slack);
        }
        else
        {
            result.Expiration.Should().BeNull();
        }
    }

    [Fact]
    public async Task A_result_call_that_joined_a_probe_hit_on_a_plain_value_reads_three_bytes_and_the_ttl_in_one_transaction()
    {
        var node = await NodeAsync();
        var (key, _, _) = await SeedAsync(node);
        _rig.Log.Take();

        var result = await JoinedAsync(node, key, null);

        result.Value.Should().Be("seed");
        AssertLiveExpiration(result.Expiration, Now + Long + Slack);
        var log = _rig.Log.Take();
        log.Select(c => c.Command).Should().Equal("GET", "MULTI", "StringGetRangeAsync", "PTTL", "EXEC");
        log.Single(c => c.Command == "EXEC").Flags.Should().HaveFlag(CommandFlags.DemandMaster);
    }

    [Theory]
    [MemberData(nameof(LookAlikes))]
    public async Task A_result_call_that_joined_a_plain_value_that_only_starts_like_a_frame_reports_its_ttl(string name, byte[] bytes)
    {
        name.Should().NotBeNull();
        foreach (var scripts in new[] { false, true })
        {
            var node = await NodeAsync(scripts, serializer: new RawStringSerializer());
            var (key, _, raw) = await SeedAsync(node);
            await StoreAsync(raw, bytes, Long);

            var result = await JoinedAsync(node, key, null);

            result.WasGenerated.Should().BeFalse();
            AssertLiveExpiration(result.Expiration, Now + Long + Slack);
        }
    }

    [Fact]
    public async Task A_result_call_that_joined_a_fill_that_met_a_fresh_frame_reports_the_logical_expiration_of_that_read()
    {
        var node = await NodeAsync(configure: o => o.RemoveTombstone = TimeSpan.FromSeconds(30));
        var id = Guid.NewGuid().ToString("N");
        CacheKey key = $"k{id}";
        (await node.Cache.SetAsync(key, "seed", Long, Ct)).Should().BeTrue();
        var raw = _rig.Raw(id);
        (await node.Cache.RemoveAsync<string>(key, Ct)).Should().BeTrue();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = node.Cache.GetOrAddAsync<string>(
            key,
            async _ =>
            {
                started.SetResult();
                await release.Task;
                return "generated";
            },
            Long,
            Windowed,
            Ct).AsTask();
        await started.Task;
        var joined = node.Cache.GetOrAddResultAsync<string>(key, _ => Task.FromResult<string?>("generated"), Long, Windowed, Ct).AsTask();
        await Db.KeyDeleteAsync(raw);
        await StoreFrameAsync(node, raw, "winner", TimeSpan.FromSeconds(30));
        release.SetResult();
        await first;

        var result = await joined;

        result.Value.Should().Be("winner");
        AssertLiveExpiration(result.Expiration, Now + TimeSpan.FromSeconds(30) + Slack);
    }
}
