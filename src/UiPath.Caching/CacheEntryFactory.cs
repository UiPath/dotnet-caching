namespace UiPath.Caching;

public sealed class CacheEntryFactory : ICacheEntryFactory
{
    private const int Untracked = -1;

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null) =>
        new CacheEntry<T>(value, expiration, properties);

    /// <summary>The library's own entry for a value that came out of a frame with a window; a custom factory is never asked for one, since only this entry holds the bounds.</summary>
    internal static ICacheEntry<T> CreateObserved<T>(T value, DateTimeOffset expiration, ObservedBounds observed, IDictionary<string, string?>? properties = null) =>
        new ObservedCacheEntry<T>(value, expiration, observed, properties);

    private struct Marks : IEquatable<Marks>
    {
        public int Read;
        // Beside Read, in the slot its padding leaves: after the longs it would grow every entry by 8 bytes.
        public int TokenChanged;
        public long ReplacedBy;
        public long Replaces;
        public long LocalDeadline;

        public bool IsTracked => Volatile.Read(ref Read) != Untracked;

        public int LastRead => Math.Max(Volatile.Read(ref Read), ILocalEntry.NeverRead);

        public readonly bool Equals(Marks other) => true;

        public override readonly bool Equals(object? obj) => obj is Marks;

        public override readonly int GetHashCode() => 0;

        public void Track(bool tracked)
        {
            if (!tracked)
            {
                Volatile.Write(ref Read, Untracked);
            }
            else if (Volatile.Read(ref Read) == Untracked)
            {
                Volatile.Write(ref Read, ILocalEntry.NeverRead);
            }
        }

        public void MarkRead(int nowSeconds)
        {
            var last = Volatile.Read(ref Read);
            if (last != nowSeconds && last != Untracked)
            {
                Volatile.Write(ref Read, nowSeconds);
            }
        }
    }

    /// <summary>The plain entry. Internal so a lookup can test its exact type, which is never an observed entry, and skip the class test of <see cref="ObservedEntry"/>.</summary>
    internal sealed record CacheEntry<T> : ICacheEntry<T>, ILocalEntry
    {
        private readonly IDictionary<string, string?>? _storedMetadata;

        // Not part of the entry's value: every copy of an entry equals the others.
        private Marks _marks;

        public CacheEntry(T? value, DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null)
        {
            Value = value;
            Expiration = expiration ?? DateTimeOffset.MaxValue;
            _storedMetadata = metadata;
        }

        public T? Value { get; private set; }

        public DateTimeOffset Expiration { get; private set; }

        public IDictionary<string, string?>? Metadata => _storedMetadata is EntryValidators validators ? validators.Shown : _storedMetadata;

        EntryValidators? ILocalEntry.Validators => _storedMetadata as EntryValidators;

        object? ICacheEntry.Value => Value;

        int ILocalEntry.LastRead => _marks.LastRead;

        bool ILocalEntry.IsTracked => _marks.IsTracked;

        long ILocalEntry.ReplacedBy
        {
            get => Volatile.Read(ref _marks.ReplacedBy);
            set => Volatile.Write(ref _marks.ReplacedBy, value);
        }

        long ILocalEntry.Replaces
        {
            get => Volatile.Read(ref _marks.Replaces);
            set => Volatile.Write(ref _marks.Replaces, value);
        }

        DateTimeOffset ILocalEntry.LocalDeadline
        {
            get => Volatile.Read(ref _marks.LocalDeadline) is var ticks and > 0 ? new DateTimeOffset(ticks, TimeSpan.Zero) : DateTimeOffset.MinValue;
            set => Volatile.Write(ref _marks.LocalDeadline, value.UtcTicks);
        }

        bool ILocalEntry.TokenChanged => Volatile.Read(ref _marks.TokenChanged) == 1;

        void ILocalEntry.MarkTokenChanged() => Volatile.Write(ref _marks.TokenChanged, 1);

        void ILocalEntry.Track(bool tracked) => _marks.Track(tracked);

        void ILocalEntry.MarkRead(int nowSeconds) => _marks.MarkRead(nowSeconds);

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new CacheEntry<T>(Value, expiration, metadata ?? (_storedMetadata as EntryValidators));
    }

    /// <summary>The entry of <see cref="CreateObserved{T}"/>: the plain entry with the bounds of its judgment, which a rebuild keeps.</summary>
    private sealed record ObservedCacheEntry<T> : ObservedEntry, ICacheEntry<T>, ILocalEntry
    {
        private readonly IDictionary<string, string?>? _storedMetadata;

        // Not part of the entry's value: every copy of an entry equals the others.
        private Marks _marks;

        public ObservedCacheEntry(T? value, DateTimeOffset expiration, ObservedBounds observed, IDictionary<string, string?>? metadata)
            : base(observed)
        {
            Value = value;
            Expiration = expiration;
            _storedMetadata = metadata;
        }

        public T? Value { get; }

        public DateTimeOffset Expiration { get; }

        public IDictionary<string, string?>? Metadata => _storedMetadata is EntryValidators { Count: 0 } ? null : _storedMetadata;

        EntryValidators? ILocalEntry.Validators => _storedMetadata as EntryValidators;

        object? ICacheEntry.Value => Value;

        int ILocalEntry.LastRead => _marks.LastRead;

        bool ILocalEntry.IsTracked => _marks.IsTracked;

        long ILocalEntry.ReplacedBy
        {
            get => Volatile.Read(ref _marks.ReplacedBy);
            set => Volatile.Write(ref _marks.ReplacedBy, value);
        }

        long ILocalEntry.Replaces
        {
            get => Volatile.Read(ref _marks.Replaces);
            set => Volatile.Write(ref _marks.Replaces, value);
        }

        DateTimeOffset ILocalEntry.LocalDeadline
        {
            get => Volatile.Read(ref _marks.LocalDeadline) is var ticks and > 0 ? new DateTimeOffset(ticks, TimeSpan.Zero) : DateTimeOffset.MinValue;
            set => Volatile.Write(ref _marks.LocalDeadline, value.UtcTicks);
        }

        bool ILocalEntry.TokenChanged => Volatile.Read(ref _marks.TokenChanged) == 1;

        ObservedBounds ILocalEntry.Observed => Observed;

        void ILocalEntry.MarkTokenChanged() => Volatile.Write(ref _marks.TokenChanged, 1);

        void ILocalEntry.Track(bool tracked) => _marks.Track(tracked);

        void ILocalEntry.MarkRead(int nowSeconds) => _marks.MarkRead(nowSeconds);

        /// <summary>Keeps the bounds, so a rebuild cannot widen them.</summary>
        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new ObservedCacheEntry<T>(Value, expiration ?? DateTimeOffset.MaxValue, Observed, metadata ?? (_storedMetadata as EntryValidators));
    }
}
