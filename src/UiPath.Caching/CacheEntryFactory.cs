namespace UiPath.Caching;

public sealed class CacheEntryFactory : ICacheEntryFactory
{
    private const int Untracked = -1;

    private readonly bool _extendable;

    public CacheEntryFactory()
    {
    }

    /// <summary>With <paramref name="extendable"/>, for a cache with no distributed tier, whose refresh moves the entry in place.</summary>
    internal CacheEntryFactory(bool extendable) => _extendable = extendable;

    public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null) =>
        _extendable ? new ExtendableCacheEntry<T>(value, expiration, properties) : new CacheEntry<T>(value, expiration, properties);

    /// <summary>The library's own entry for a value that came out of a frame with a window; a custom factory is never asked for one, since only this entry holds the bounds.</summary>
    internal static ICacheEntry<T> CreateObserved<T>(T value, DateTimeOffset expiration, ObservedBounds observed, IDictionary<string, string?>? properties = null) =>
        new ObservedCacheEntry<T>(value, expiration, observed, properties);

    private struct Marks : IEquatable<Marks>
    {
        public int Read;
        // Beside Read, in the slot its padding leaves: after the longs they would grow every entry by 8 bytes.
        public short OffsetMinutes;
        public bool TokenChanged;
        public long Replaces;

        // Local-only entries can report a deadline and shared-tier entries can link a refresh.
        // The negative UTC ticks of a deadline and the positive replacement number share this slot; a local-only entry is numbered once its token expired it.
        private long _replacementOrDeadline;

        public long ReplacedBy
        {
            get => Math.Max(Volatile.Read(ref _replacementOrDeadline), ILocalEntry.NoRefresh);
            set => Volatile.Write(ref _replacementOrDeadline, value);
        }

        public DateTimeOffset LocalDeadline
        {
            get => Volatile.Read(ref _replacementOrDeadline) is var stamp and < 0 ? new DateTimeOffset(-stamp, TimeSpan.Zero) : DateTimeOffset.MinValue;
            set => Stamp(-value.UtcTicks);
        }

        public bool IsTracked => Volatile.Read(ref Read) != Untracked;

        public int LastRead => Math.Max(Volatile.Read(ref Read), ILocalEntry.NeverRead);

        public readonly bool Equals(Marks other) => true;

        public override readonly bool Equals(object? obj) => obj is Marks;

        public override readonly int GetHashCode() => 0;

        public void NumberReplacement(ref long numbers)
        {
            if (ReplacedBy == ILocalEntry.NoRefresh)
            {
                Stamp(Interlocked.Increment(ref numbers));
            }
        }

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

        // Over a deadline or nothing, never over a number: what was built over the entry is found by it.
        private void Stamp(long stamp)
        {
            var held = Volatile.Read(ref _replacementOrDeadline);
            while (held <= ILocalEntry.NoRefresh)
            {
                var found = Interlocked.CompareExchange(ref _replacementOrDeadline, stamp, held);
                if (found == held)
                {
                    return;
                }

                held = found;
            }
        }
    }

    /// <summary>What the entry is registered with on its topic, held in a struct so it takes no part in record equality.</summary>
    private struct Registered : IEquatable<Registered>
    {
        public object? With;

        public readonly bool Equals(Registered other) => true;

        public override readonly bool Equals(object? obj) => obj is Registered;

        public override readonly int GetHashCode() => 0;
    }

    /// <summary>The memory cache's entry of an extendable item, held in a struct so it takes no part in record equality.</summary>
    private struct Held : IEquatable<Held>
    {
        public Microsoft.Extensions.Caching.Memory.ICacheEntry? Entry;

        public readonly bool Equals(Held other) => true;

        public override readonly bool Equals(object? obj) => obj is Held;

        public override readonly int GetHashCode() => 0;
    }

    internal abstract record LocalEntry : ILocalEntry
    {
        // Marks are excluded from record equality.
        private Marks _marks;

        private protected LocalEntry(IDictionary<string, string?>? metadata) => StoredMetadata = metadata;

        EntryValidators? ILocalEntry.Validators => StoredMetadata as EntryValidators;

        int ILocalEntry.LastRead => _marks.LastRead;

        bool ILocalEntry.IsTracked => _marks.IsTracked;

        long ILocalEntry.ReplacedBy
        {
            get => _marks.ReplacedBy;
            set => _marks.ReplacedBy = value;
        }

        long ILocalEntry.Replaces
        {
            get => Volatile.Read(ref _marks.Replaces);
            set => Volatile.Write(ref _marks.Replaces, value);
        }

        DateTimeOffset ILocalEntry.LocalDeadline
        {
            get => _marks.LocalDeadline;
            set => _marks.LocalDeadline = value;
        }

        bool ILocalEntry.TokenChanged => Volatile.Read(ref _marks.TokenChanged);

        /// <summary>What a cache with one observer on a topic for all its entries keeps of this one; null when it keeps nothing, and always on an entry kind with no room for it.</summary>
        internal virtual object? Registration => null;

        /// <summary>Whether the entry kind has room for a registration.</summary>
        internal virtual bool Registers => false;

        private protected IDictionary<string, string?>? StoredMetadata { get; }

        void ILocalEntry.MarkTokenChanged() => Volatile.Write(ref _marks.TokenChanged, true);

        void ILocalEntry.NumberReplacement(ref long numbers) => _marks.NumberReplacement(ref numbers);

        void ILocalEntry.Track(bool tracked) => _marks.Track(tracked);

        void ILocalEntry.MarkRead(int nowSeconds) => _marks.MarkRead(nowSeconds);

        /// <summary>Puts <paramref name="registration"/> in place of <paramref name="expected"/>, which is null on the first store of the entry. False, with nothing changed, when the entry holds something else or its kind has no room.</summary>
        internal virtual bool TryRegister(object registration, object? expected) => false;

        /// <summary>The UTC ticks of <paramref name="expiration"/>, with its offset kept beside the marks: the two take 8 bytes of the entry, a DateTimeOffset takes 16.</summary>
        private protected long Pack(DateTimeOffset expiration)
        {
            _marks.OffsetMinutes = (short)(expiration.Offset.Ticks / TimeSpan.TicksPerMinute);
            return expiration.UtcTicks;
        }

        /// <summary>The expiration that <see cref="Pack"/> took apart, with the offset it was given.</summary>
        private protected DateTimeOffset Unpack(long utcTicks) =>
            _marks.OffsetMinutes is var minutes and not 0
                ? new DateTimeOffset(utcTicks + (minutes * TimeSpan.TicksPerMinute), new TimeSpan(minutes * TimeSpan.TicksPerMinute))
                : new DateTimeOffset(utcTicks, TimeSpan.Zero);
    }

    /// <summary>The plain entry. Internal so a lookup can test its exact type, which is never an observed entry, and skip the class test of <see cref="ObservedEntry"/>.</summary>
    internal sealed record CacheEntry<T> : LocalEntry, ICacheEntry<T>
    {
        // Packed, which leaves room for the registration in an entry of the same size.
        private long _expiration;
        private Registered _registered;

        public CacheEntry(T? value, DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null)
            : base(metadata)
        {
            Value = value;
            _expiration = Pack(expiration ?? DateTimeOffset.MaxValue);
        }

        public T? Value { get; private set; }

        public DateTimeOffset Expiration
        {
            get => Unpack(_expiration);
            private set => _expiration = Pack(value);
        }

        public IDictionary<string, string?>? Metadata => StoredMetadata is EntryValidators validators ? validators.Shown : StoredMetadata;

        object? ICacheEntry.Value => Value;

        internal override object? Registration => Volatile.Read(ref _registered.With);

        internal override bool Registers => true;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new CacheEntry<T>(Value, expiration, metadata ?? (StoredMetadata as EntryValidators));

        internal override bool TryRegister(object registration, object? expected) =>
            ReferenceEquals(Interlocked.CompareExchange(ref _registered.With, registration, expected), expected);
    }

    /// <summary>An entry whose lifetime a refresh moves in place.</summary>
    internal abstract record ExtendableEntry : LocalEntry
    {
        // Ticks and not a DateTimeOffset: a reader never sees a torn move, and the entry is no larger than the plain one.
        private long _expiration;
        private Held _held;

        private protected ExtendableEntry(DateTimeOffset expiration, IDictionary<string, string?>? metadata)
            : base(metadata) => _expiration = expiration.UtcTicks;

        public DateTimeOffset Expiration => new(Volatile.Read(ref _expiration), TimeSpan.Zero);

        internal Microsoft.Extensions.Caching.Memory.ICacheEntry? MemoryEntry
        {
            get => _held.Entry;
            set => _held.Entry = value;
        }

        internal void MoveExpiration(DateTimeOffset expiration) => Volatile.Write(ref _expiration, expiration.UtcTicks);
    }

    /// <summary>The plain entry of a cache with no distributed tier. Internal for the same exact-type test as <see cref="CacheEntry{T}"/>.</summary>
    internal sealed record ExtendableCacheEntry<T> : ExtendableEntry, ICacheEntry<T>
    {
        public ExtendableCacheEntry(T? value, DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null)
            : base(expiration ?? DateTimeOffset.MaxValue, metadata) => Value = value;

        public T? Value { get; }

        public IDictionary<string, string?>? Metadata => StoredMetadata is EntryValidators validators ? validators.Shown : StoredMetadata;

        object? ICacheEntry.Value => Value;

        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new ExtendableCacheEntry<T>(Value, expiration, metadata ?? (StoredMetadata as EntryValidators));
    }

    /// <summary>The entry of <see cref="CreateObserved{T}"/>: the plain entry with the bounds of its judgment, which a rebuild keeps.</summary>
    private sealed record ObservedCacheEntry<T> : ObservedEntry, ICacheEntry<T>
    {
        public ObservedCacheEntry(T? value, DateTimeOffset expiration, ObservedBounds observed, IDictionary<string, string?>? metadata)
            : base(observed, metadata)
        {
            Value = value;
            Expiration = expiration;
        }

        public T? Value { get; }

        public DateTimeOffset Expiration { get; }

        public IDictionary<string, string?>? Metadata => StoredMetadata is EntryValidators { Count: 0 } ? null : StoredMetadata;

        object? ICacheEntry.Value => Value;

        /// <summary>Keeps the bounds, so a rebuild cannot widen them.</summary>
        public ICacheEntry NewEntry(DateTimeOffset? expiration = null, IDictionary<string, string?>? metadata = null) =>
            new ObservedCacheEntry<T>(Value, expiration ?? DateTimeOffset.MaxValue, Observed, metadata ?? (StoredMetadata as EntryValidators));
    }
}
