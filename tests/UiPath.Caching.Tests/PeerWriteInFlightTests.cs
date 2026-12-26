using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A write of this node whose reply comes after a peer's later write was heard leaves no older value in the local tier.</summary>
public class PeerWriteInFlightTests
{
    private const string Key = "k";

    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    public enum Write
    {
        Set,
        SetBatch,
        SetMany,
        TryAdd,
        Recorded,
    }

    public enum Taken
    {
        Write,
        BackgroundWrite,
        Read,
        Generated,
        BackgroundGenerated,
    }

    public static MatrixTheoryData<Taken, bool, bool> Moments { get; } = new(Enum.GetValues<Taken>(), [false, true], [false, true]);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Write.Set, true, false)]
    [InlineData(Write.Set, true, true)]
    [InlineData(Write.Set, false, false)]
    [InlineData(Write.Set, false, true)]
    [InlineData(Write.SetBatch, true, false)]
    [InlineData(Write.SetBatch, true, true)]
    [InlineData(Write.SetBatch, false, false)]
    [InlineData(Write.SetBatch, false, true)]
    [InlineData(Write.SetMany, true, false)]
    [InlineData(Write.SetMany, true, true)]
    [InlineData(Write.SetMany, false, false)]
    [InlineData(Write.SetMany, false, true)]
    [InlineData(Write.TryAdd, true, false)]
    [InlineData(Write.TryAdd, true, true)]
    [InlineData(Write.TryAdd, false, false)]
    [InlineData(Write.TryAdd, false, true)]
    [InlineData(Write.Recorded, true, false)]
    [InlineData(Write.Recorded, true, true)]
    [InlineData(Write.Recorded, false, false)]
    [InlineData(Write.Recorded, false, true)]
    public async Task A_write_that_returns_after_a_peer_s_later_write_was_heard_does_not_keep_the_older_value(Write write, bool read, bool shares)
    {
        using var c = new CachePeers(Clock) { ListableLocal = shares };
        var (node, other) = (c.Add("a"), c.Add("b"));
        if (read)
        {
            await node.Cache.GetAsync<string>(Key, Ct);
        }

        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var early = WriteAsync(node, write, "earlier");
        early.IsCompleted.Should().BeFalse();
        await other.Cache.SetAsync(Key, "later", Ct);

        held.SetResult();
        await early;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
        node.TookTokens.Should().Be(!shares);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_during_which_only_another_key_changed_is_kept(bool shares)
    {
        using var c = new CachePeers(Clock) { ListableLocal = shares };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await other.Cache.SetAsync(Key, "older", Ct);
        var stored = c.Store.Values.Keys.Single();
        stored.Should().EndWith(Key);
        var another = Enumerable.Range(0, 100).Select(i => $"o{i}").First(o => BackgroundWrites.Stripe(stored[..^Key.Length] + o) != BackgroundWrites.Stripe(stored));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        var write = WriteAsync(node, Write.Set, "mine");
        await other.Cache.SetAsync(another, "later", Ct);

        held.SetResult();
        await write;
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("mine");
        node.Inner.SingleReads.Should().Be(0);
        node.TookTokens.Should().Be(!shares);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public async Task A_background_write_promoted_while_a_peer_s_write_is_delivered_or_lost_does_not_stay(bool committing, bool shares, bool lost)
    {
        using var c = new CachePeers(Clock) { AutoDeliver = false, StoresAgain = true, ListableLocal = shares };
        var hook = new StoreHook();
        var (node, other) = (c.Add("a", hook.Options), c.Add("b"));
        var held = new TaskCompletionSource();
        node.Inner.AfterWrite = held.Task;
        await node.Cache.SetAsync(Key, "earlier", new CachePolicy { BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = false }, Ct);
        await CachePeers.Until(() => c.Store.Values.Values.Contains("earlier"));
        await other.Cache.SetAsync(Key, "later", Ct);
        node.TookTokens.Should().Be(!shares, "the first store takes no token where one observer hears the topic for all entries");
        var observers = node.Subscribers.ToArray();
        var told = 0;
        if (committing)
        {
            node.BeforeCommit = shares ? null : _ => Deliver();
            hook.BeforeCommit = shares ? Deliver : null;
        }

        held.SetResult();
        await node.Settled();
        node.BeforeCommit = null;
        hook.BeforeCommit = null;
        told.Should().Be(committing ? 1 : 0);
        if (!committing)
        {
            Deliver();
        }

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");

        void Deliver()
        {
            told++;
            foreach (var observer in observers)
            {
                if (lost)
                {
                    ((IMissedEventsObserver)observer).OnEventsMissed(MissedEventsReason.Lost);
                }
                else
                {
                    c.Deliver(observer, other.Published[^1]);
                }
            }
        }
    }

    /// <summary>The cache reads the clock before, inside and after each store, so the peer's write lands and is told at one moment after another of the node's own operation.</summary>
    [Theory]
    [MemberData(nameof(Moments))]
    public async Task A_peer_s_write_told_or_lost_at_any_look_at_the_clock_leaves_no_older_copy(Taken taken, bool shares, bool lost)
    {
        var told = 0;
        for (var look = 0; told == look; look++)
        {
            var clock = new ManualTimeProvider(Clock.GetUtcNow());
            using var c = new CachePeers(clock) { ListableLocal = shares, AutoDeliver = false };
            var (node, other) = (c.Add("a"), c.Add("b", clock: Clock, localClock: Clock));
            if (taken == Taken.Read)
            {
                await other.Cache.SetAsync(Key, "older", Ct);
            }

            await node.Cache.GetAsync<string>("absent", Ct);
            AtLook(clock, look, () =>
            {
                told++;
                other.Cache.SetAsync(Key, "later", Ct).AsTask().GetAwaiter().GetResult();
                if (lost)
                {
                    node.Subject.Invalidate(MissedEventsReason.Lost);
                }
                else
                {
                    c.Deliver(node, other.Published[^1]);
                }
            });

            await TakeAsync(node, taken);
            await node.Settled();
            clock.BeforeNextRead(static () => { });

            (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be((string?)c.Store.Values.Single().Value, "the peer's write was told at look {0}", look);
            if (told == look)
            {
                // Nothing was told, so no promotion had to store its entry again, which takes a token.
                node.TookTokens.Should().Be(!shares);
            }
        }

        told.Should().BeGreaterThan(1, "a store reads the clock before it commits and as it commits");
    }

    private static void AtLook(ManualTimeProvider clock, int look, Action act)
    {
        var left = look;
        clock.BeforeNextRead(Looked);

        void Looked()
        {
            if (left-- == 0)
            {
                act();
            }
            else
            {
                clock.BeforeNextRead(Looked);
            }
        }
    }

    private static async Task TakeAsync(CachePeers.Node node, Taken taken)
    {
        var background = new CachePolicy { BackgroundDistributedWrite = true };
        switch (taken)
        {
            case Taken.Write:
                await node.Cache.SetAsync(Key, "mine", Ct);
                break;
            case Taken.BackgroundWrite:
                await node.Cache.SetAsync(Key, "mine", background, Ct);
                break;
            case Taken.Read:
                await node.Cache.GetAsync<string>(Key, Ct);
                break;
            default:
                await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("mine"), taken == Taken.Generated ? null : background, Ct);
                break;
        }
    }

    private static async Task WriteAsync(CachePeers.Node node, Write write, string value)
    {
        switch (write)
        {
            case Write.Set:
                (await node.Cache.SetAsync(Key, value, Ct)).Should().BeTrue();
                break;
            case Write.SetBatch:
                (await node.Cache.SetAsync<string>([new(Key, value), new("other", value)], Ct)).Should().BeTrue();
                break;
            case Write.SetMany:
                (await node.Cache.SetManyAsync<string>([new(Key, value), new("other", value)], null, Ct)).Should().BeEmpty();
                break;
            case Write.Recorded:
                (await ((IMigrationCache)node.Cache).WriteAsync(Key, value, Clock.GetUtcNow().AddHours(1), null, Ct)).Should().Be(StoreOutcome.Committed);
                break;
            default:
                (await node.Cache.TryAddAsync(Key, value, Ct)).Should().BeTrue();
                break;
        }
    }
}
