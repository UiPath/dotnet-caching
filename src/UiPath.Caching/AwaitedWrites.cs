using System.Runtime.InteropServices;

namespace UiPath.Caching;

/// <summary>The keys with an awaited write in flight. Writes of one key that overlap can be answered in another order than the shared tier took them: such a key stays marked until none of its writes is in flight.</summary>
internal sealed class AwaitedWrites
{
    private const int Shards = 64;

    private readonly Shard[] _shards = CreateShards();
    private long _batches;

    /// <param name="ordered">Whether the write takes a place among the background writes of the key.</param>
    /// <param name="keeps">False for a write that never tells a version, as a removal.</param>
    public void Enter(string key, bool ordered, bool keeps) => Enter(key, ordered, keeps, 0);

    /// <summary>Enters a batch, which writes each key once however often it names it; returns the keys to leave with.</summary>
    public string[] Enter(string[] keys, bool ordered, bool keeps)
    {
        var batch = Interlocked.Increment(ref _batches);
        List<string>? entered = null;
        for (var i = 0; i < keys.Length; i++)
        {
            if (Enter(keys[i], ordered, keeps, batch))
            {
                entered?.Add(keys[i]);
            }
            else
            {
                entered ??= [.. keys.AsSpan(0, i)];
            }
        }

        return entered is null ? keys : [.. entered];
    }

    /// <summary>A write entered out of the order has taken a place in it after all.</summary>
    public void Order(string key)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            CollectionsMarshal.GetValueRefOrNullRef(shard.Writes, name).Unordered--;
        }
    }

    public void Leave(string key, bool ordered)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            ref var slot = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Writes, name);
            if (--slot.Count == 0)
            {
                shard.Writes.Remove(name);
            }
            else if (!ordered)
            {
                slot.Unordered--;
            }
        }
    }

    /// <summary>A write that is not entered here has landed: a write of the key in flight may be older.</summary>
    public void Overlap(string key)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            ref var slot = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Writes, name);
            if (!Unsafe.IsNullRef(ref slot))
            {
                slot.Overlapped = true;
                slot.Unversioned = true;
            }
        }
    }

    /// <summary>A write in flight took no version, or it is not known which: versions no longer tell the order of the key's writes. True when it overlapped another one.</summary>
    public bool Unversioned(string key)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            ref var slot = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Writes, name);
            slot.Unversioned = true;
            return slot.Overlapped;
        }
    }

    /// <summary>Whether a write in flight, which took <paramref name="version"/> or none, may be older than another one that overlapped it.</summary>
    public bool Overlapped(string key, long version)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            ref var slot = ref CollectionsMarshal.GetValueRefOrNullRef(shard.Writes, name);
            return version == 0 ? slot.Overlapped : slot.Unversioned;
        }
    }

    /// <summary>Whether a write of the key is in flight that has no place in the order.</summary>
    public bool AnyUnordered(string key)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            return shard.Writes.TryGetValue(name, out var slot) && slot.Unordered != 0;
        }
    }

    private static Shard[] CreateShards()
    {
        var shards = new Shard[Shards];
        for (var i = 0; i < shards.Length; i++)
        {
            shards[i] = new Shard();
        }

        return shards;
    }

    // False when the batch has entered the key already. One that another write entered since counts twice, and is left twice: it is marked either way.
    private bool Enter(string key, bool ordered, bool keeps, long batch)
    {
        var name = new Name(key);
        var shard = ShardOf(name);
        lock (shard.Gate)
        {
            ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(shard.Writes, name, out var overlaps);
            if (overlaps && batch != 0 && slot.Batch == batch)
            {
                return false;
            }

            slot.Count++;
            slot.Batch = batch;
            slot.Overlapped |= overlaps;
            slot.Unversioned |= !keeps;
            if (!ordered)
            {
                slot.Unordered++;
            }

            return true;
        }
    }

    private Shard ShardOf(in Name name) => _shards[(uint)name.Hash % Shards];

    // Hashed once for the shard and its table.
    private readonly struct Name(string key) : IEquatable<Name>
    {
        public readonly int Hash = StringComparer.Ordinal.GetHashCode(key);
        private readonly string _key = key;

        public bool Equals(Name other) => string.Equals(_key, other._key, StringComparison.Ordinal);

        public override bool Equals(object? obj) => obj is Name other && Equals(other);

        public override int GetHashCode() => Hash;
    }

    private struct Slot
    {
        public int Count;
        public int Unordered;
        public long Batch;
        public bool Overlapped;
        public bool Unversioned;
    }

    private sealed class Shard
    {
        public readonly Lock Gate = new();
        public readonly Dictionary<Name, Slot> Writes = [];
    }
}
