using System.Runtime.InteropServices;

namespace UiPath.Caching;

/// <summary>Keys with a fill in progress, each with a version that moves when the key changes: in shards, so a change takes only its own shard's lock, and none while no fill is in progress.</summary>
internal sealed class FillWatches
{
    private const int Shards = 64;

    private readonly Shard[] _shards = CreateShards();
    private int _watched;

    public bool Any => Volatile.Read(ref _watched) != 0;

    /// <summary>Starts or joins a key watch. With independent timing, the token carries this fill's start while sharing the key's change tracking. A watch hears the clears of <paramref name="topic"/>, and of every topic when it has none or the key's fills name more than one.</summary>
    public long Begin(string key, long started = 0, bool independentTiming = false, TopicKey topic = default)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            ref var watch = ref CollectionsMarshal.GetValueRefOrAddDefault(shard.Watches, key, out var exists);
            if (!exists)
            {
                watch.Version = ++shard.Sequence;
                watch.Started = started;
                watch.Topic = topic;
                Interlocked.Increment(ref _watched);
            }
            else if (watch.Topic != topic)
            {
                watch.Topic = default;
            }

            watch.Count++;
            var version = watch.Version + shard.Epoch;
            if (!independentTiming)
            {
                return version;
            }

            var token = --shard.RetrySequence;
            (shard.Retries ??= []).Add(token, new RetryWatch(version, started));
            return token;
        }
    }

    /// <summary>Another hold on the running watch of the key, which <see cref="End"/> gives back; none when the key is not watched.</summary>
    public void Retain(string key, long token = BackgroundWrites.Untracked)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            if (!Unsafe.IsNullRef(ref watch))
            {
                watch.Count++;
                ref var retry = ref FindRetry(shard, token);
                if (!Unsafe.IsNullRef(ref retry))
                {
                    retry.Count++;
                }
            }
        }
    }

    public void End(string key, long token = BackgroundWrites.Untracked)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            ref var retry = ref FindRetry(shard, token);
            if (!Unsafe.IsNullRef(ref retry) && --retry.Count == 0)
            {
                shard.Retries!.Remove(token);
            }

            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            if (!Unsafe.IsNullRef(ref watch) && --watch.Count == 0)
            {
                shard.Watches.Remove(key);
                Interlocked.Decrement(ref _watched);
            }
        }
    }

    /// <summary>True while the key is watched and nothing has changed it since <paramref name="token"/> was taken.</summary>
    public bool Intact(string key, long token)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            if (token < BackgroundWrites.Untracked)
            {
                ref var retry = ref FindRetry(shard, token);
                if (Unsafe.IsNullRef(ref retry))
                {
                    return false;
                }

                token = retry.Version;
            }

            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            return !Unsafe.IsNullRef(ref watch) && watch.Version + shard.Epoch == token;
        }
    }

    /// <summary>The token's independent start or the shared watch's start; 0 for an ended or untimed watch.</summary>
    public long Started(string key, long token)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            if (token < BackgroundWrites.Untracked)
            {
                ref var retry = ref FindRetry(shard, token);
                return Unsafe.IsNullRef(ref retry) ? 0 : retry.Started;
            }

            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            return Unsafe.IsNullRef(ref watch) ? 0 : watch.Started;
        }
    }

    public void Changed(string key)
    {
        if (!Any)
        {
            return;
        }

        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            if (!Unsafe.IsNullRef(ref watch))
            {
                watch.Version++;
            }
        }
    }

    /// <summary>What a peer did to the key; told after <see cref="Changed"/>.</summary>
    public void Heard(string key, PeerChangeKinds change)
    {
        if (!Any || change == PeerChangeKinds.None)
        {
            return;
        }

        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            if (!Unsafe.IsNullRef(ref watch))
            {
                watch.Hear(change, watch.Version + shard.Epoch);
            }
        }
    }

    /// <summary>What a peer did to every key of the topic, or to those that start with <paramref name="prefix"/>; told after <see cref="ChangedAll"/>.</summary>
    public void HeardAll(TopicKey topic, PeerChangeKinds change, string prefix)
    {
        if (!Any || change == PeerChangeKinds.None)
        {
            return;
        }

        foreach (var shard in _shards)
        {
            lock (shard.Gate)
            {
                foreach (var key in shard.Watches.Keys)
                {
                    ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
                    if ((watch.Topic == topic || watch.Topic == default) && key.StartsWith(prefix, StringComparison.Ordinal))
                    {
                        watch.Hear(change, watch.Version + shard.Epoch);
                    }
                }
            }
        }
    }

    /// <summary>What peers did to the key since <paramref name="token"/> was taken, while it is watched.</summary>
    public PeerChangeKinds HeardSince(string key, long token)
    {
        var shard = ShardOf(key);
        lock (shard.Gate)
        {
            if (token < BackgroundWrites.Untracked)
            {
                ref var retry = ref FindRetry(shard, token);
                if (Unsafe.IsNullRef(ref retry))
                {
                    return PeerChangeKinds.None;
                }

                token = retry.Version;
            }

            ref var watch = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Watches, key);
            return Unsafe.IsNullRef(ref watch) ? PeerChangeKinds.None : watch.HeardSince(token);
        }
    }

    /// <summary>The keys watched now.</summary>
    public string[] Keys()
    {
        if (!Any)
        {
            return [];
        }

        var keys = new List<string>();
        foreach (var shard in _shards)
        {
            lock (shard.Gate)
            {
                keys.AddRange(shard.Watches.Keys);
            }
        }

        return [.. keys];
    }

    /// <summary>Every watch of every key, running or later, is past the tokens taken so far.</summary>
    public void ChangedAll()
    {
        if (!Any)
        {
            return;
        }

        foreach (var shard in _shards)
        {
            lock (shard.Gate)
            {
                shard.Epoch++;
            }
        }
    }

    private static ref RetryWatch FindRetry(Shard shard, long token) =>
        ref (token < BackgroundWrites.Untracked && shard.Retries is { } retries
            ? ref CollectionsMarshal.GetValueRefOrNullRef(retries, token)
            : ref Unsafe.NullRef<RetryWatch>());

    private static Shard[] CreateShards()
    {
        var shards = new Shard[Shards];
        for (var i = 0; i < shards.Length; i++)
        {
            shards[i] = new Shard();
        }

        return shards;
    }

    private Shard ShardOf(string key) => _shards[(uint)StringComparer.Ordinal.GetHashCode(key) % Shards];

    private struct Watch
    {
        public int Count;
        public long Version;
        public long Started;
        public TopicKey Topic;

        // The version the last of each change by a peer left, 0 with none.
        private long _removedAt;
        private long _writtenAt;
        private long _undoneAt;

        public void Hear(PeerChangeKinds change, long version)
        {
            _removedAt = change.HasFlag(PeerChangeKinds.Removal) ? version : _removedAt;
            _writtenAt = change.HasFlag(PeerChangeKinds.Write) ? version : _writtenAt;
            _undoneAt = change.HasFlag(PeerChangeKinds.Undo) ? version : _undoneAt;
        }

        public readonly PeerChangeKinds HeardSince(long version) =>
            (_removedAt > version ? PeerChangeKinds.Removal : PeerChangeKinds.None)
            | (_writtenAt > version ? PeerChangeKinds.Write : PeerChangeKinds.None)
            | (_undoneAt > version ? PeerChangeKinds.Undo : PeerChangeKinds.None);
    }

    private struct RetryWatch(long version, long started)
    {
        public readonly long Version = version;
        public readonly long Started = started;
        public int Count = 1;
    }

    private sealed class Shard
    {
        public readonly Lock Gate = new();
        public readonly Dictionary<string, Watch> Watches = [with(StringComparer.Ordinal)];

        // Under Gate: the last version a watch began at, and the changes of every key at once.
        public long Sequence;
        public long Epoch;

        // Negative retry tokens are separate from the shared watch versions and the untracked token.
        public long RetrySequence = BackgroundWrites.Untracked;
        public Dictionary<long, RetryWatch>? Retries;
    }
}
