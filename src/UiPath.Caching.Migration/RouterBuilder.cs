using System.Buffers;
using System.Runtime.ExceptionServices;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

public sealed class RouterBuilder
{
    private static readonly SearchValues<char> ForbiddenVersionCharacters = SearchValues.Create("@+={} ");
    private static readonly TimeSpan DefaultBypassPollInterval = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan DefaultCutoverPollInterval = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan DefaultGroupPollInterval = TimeSpan.FromSeconds(30);
    private readonly List<Func<RouterCore, (string Name, Type Type, object Cache)>> _registrations = [];
    private readonly Dictionary<string, RoutedEntry> _routed = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _sourcelessGroups = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _names = [with(StringComparer.Ordinal)];
    private readonly StackReservedKeyspace _reserved = new();
    private readonly Lock _bindGate = new();
    private readonly Dictionary<string, string> _excluded = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _hashNames = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, int> _hashMaxFields = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _setNames = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, ISetCache> _setCaches = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, Func<IServiceProvider, ISetCache>> _setFactories = [with(StringComparer.Ordinal)];
    private readonly Dictionary<Func<string>, string?> _versions = [];
    private (IMigrationStageSource Stages, KeyMoveBuilder Builder)? _keyMove;
    private IServiceProvider? _boundTo;
    private ExceptionDispatchInfo? _failure;

    internal IReadOnlyList<Func<RouterCore, (string Name, Type Type, object Cache)>> Registrations => _registrations;

    internal IReadOnlyDictionary<string, string> Excluded => _excluded;

    internal Func<string, CancellationToken, ValueTask<bool>>? LibraryPredicate { get; private set; }

    internal TimeSpan LibraryPollInterval { get; private set; } = DefaultGroupPollInterval;

    internal Func<string, CancellationToken, ValueTask<bool>>? CutoverPredicate { get; private set; }

    internal TimeSpan CutoverPollInterval { get; private set; } = DefaultCutoverPollInterval;

    internal ISerializerProxy<byte[]>? Envelope { get; private set; }

    internal bool InPlaceKeepsSystemFields => Envelope is null;

    internal Func<string, CancellationToken, ValueTask<string?>>? WriteFormatPredicate { get; private set; }

    internal TimeSpan WriteFormatPollInterval { get; private set; } = DefaultGroupPollInterval;

    internal Action<ICachingBuilder>? ValueSerializers { get; private set; }

    internal TimeSpan? SettleBound { get; private set; }

    internal Func<CancellationToken, ValueTask<bool>>? BypassFlag { get; private set; }

    internal TimeSpan BypassPollInterval { get; private set; } = DefaultBypassPollInterval;

    internal string? NodeIdentity { get; private set; }

    internal TimeSpan? SourceTimeout { get; private set; }

    internal long? StreamMaxLength { get; private set; }

    internal TimeSpan CleanupBound { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>The options of the mover hosts the router runs; null for the defaults.</summary>
    internal MoverOptions? MoverOptions { get; set; }

    /// <summary>Test seam: the WAIT timeout of the key move's replica probes; null for the defaults.</summary>
    internal TimeSpan? ReplicaProbeWait { get; set; }

    /// <summary>The schedule point of the mover's promotions, which tests hold steps at; null for none.</summary>
    internal ISchedulePoint? MoverSchedule { get; set; }

    /// <summary>Test seam: overrides the clock used by mover units.</summary>
    internal TimeProvider? MoverClock { get; set; }

    internal Func<IDatabase>? SourceDatabase { get; private set; }

    internal IChannelBridge? Bridge { get; private set; }

    internal int BridgeMaxPending { get; private set; } = BridgeHost.DefaultMaxPending;

    /// <summary>The router also publishes on, and listens to, the topic a direct cache of each value type uses.</summary>
    internal bool DirectPeerTopics { get; private set; }

    /// <summary>The strategy that names those topics; null for the default one with the router stack's separator.</summary>
    internal ITopicKeyStrategy? DirectTopicKeys { get; private set; }

    internal KeyMoveSetup? KeyMove { get; private set; }

    /// <summary>The instance move: its source connector and stage source; null when the router runs none.</summary>
    internal InstanceMoveSpec? InstanceMove { get; private set; }

    internal MoveModePick? ModePick { get; private set; }

    /// <summary>The groups that have an instance move; a set cache of one starts closed, as a cache the key move setup names does.</summary>
    internal HashSet<string> InstanceMoveGroups { get; } = [with(StringComparer.Ordinal)];

    internal IReadOnlyDictionary<string, RoutedEntry> Routed => _routed;

    /// <summary>Whether any registered cache keeps a source.</summary>
    internal bool HasSource => _routed.Values.Any(entry => !entry.Sourceless);

    /// <summary>The groups with a cache registered with no source.</summary>
    internal IReadOnlyCollection<string> SourcelessGroups => _sourcelessGroups;

    /// <summary>The names registered with <see cref="AddHash{T}"/>, which decide the kind of the key move caches.</summary>
    internal IReadOnlySet<string> HashNames => _hashNames;

    /// <summary>The names registered with <see cref="AddSet(RouterSetCacheRegistration)"/>.</summary>
    internal IReadOnlySet<string> SetNames => _setNames;

    /// <summary>Whether the instance move's destination is a connector of its own: a set cache no move touches is then closed until the library has started and checked it.</summary>
    internal bool SetsWaitForLibrary { get; set; }

    /// <summary>Whether the operator asserts that the instance move's destination is isolated from the application: from the move's options or the router's section. It is never proved; it opens the start checks of the Redis set caches and of two maintainers, which a probe may still refuse.</summary>
    internal bool DestinationIsolated { get; set; }

    /// <summary>How the router asks whether the stack publishes over Redis Streams, when the library starts; a test replaces it.</summary>
    internal Func<IServiceProvider, bool>? StreamsSelected { get; set; }

    public RouterBuilder Add<T>(RouterCacheRegistration<T> registration)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Name);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Group);
        registration = registration.WithReservedKeys(_reserved);
        RouterGroupNames.ThrowIfInvalid(registration.Group, nameof(registration));
        RequireSourceChoice(registration.WithoutSource, registration.Source is not null, registration.Name, nameof(registration));
        ArgumentOutOfRangeException.ThrowIfLessThan(registration.LocalCap, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(registration.PendingWindow, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(registration.PendingWindow, LibrarySettleBound.Horizon);
        if (registration.ClearScanTimeout is { } scanTimeout)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(scanTimeout, TimeSpan.Zero);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(scanTimeout, TimeSpan.FromMilliseconds(uint.MaxValue - 1));
        }

        var (version, previous) = ReadVersions(registration.Version, registration.PreviousVersion, registration.StandardKeyFormat, registration.Parts, registration.RedisKey, registration.Name, nameof(registration));
        var sourceOwnsLayout = registration.Source is IInPlaceSourceCache<T>;
        var moveSource = registration.Source as IKeyMoveSource<T>;
        var sourceKeyKind = moveSource?.MoveKeyType switch
        {
            null => (KeyMoveKind?)null,
            RedisType.String => KeyMoveKind.String,
            RedisType.Hash => KeyMoveKind.Hash,
            _ => throw new ArgumentException("A key move source must store strings or hashes.", nameof(registration)),
        };
        var validation = moveSource is null ? null : SourceLayoutValidation(moveSource.MoveWriteScript, moveSource.MoveMatchScript, nameof(registration));

        if (sourceOwnsLayout && version is not null)
        {
            throw new ArgumentException($"Cache '{registration.Name}' uses an in-place source and cannot register a versioned key layout.", nameof(registration));
        }

        if (_excluded.ContainsKey(registration.Name))
        {
            throw new ArgumentException($"Cache '{registration.Name}' is listed as excluded, so it cannot also be registered.", nameof(registration));
        }

        if (!_names.Add(registration.Name))
        {
            throw new ArgumentException($"A cache named '{registration.Name}' is already registered.", nameof(registration));
        }

        if (registration.WithoutSource)
        {
            _sourcelessGroups.Add(registration.Group);
        }

        _routed[registration.Name] = new RoutedEntry(registration.Group, registration.RedisKey, version, previous, registration.StandardKeyFormat, registration.Parts)
        {
            SourceOwnsLayout = sourceOwnsLayout,
            Sourceless = registration.WithoutSource,
            SourceKeyKind = sourceKeyKind,
            SourceLayoutValidation = validation,
            ReadSourcePayloadBytes = moveSource is null ? null : async (key, token) =>
                (await moveSource.ReadMoveSnapshotAsync(key, token).ConfigureAwait(false)).Validity?.StoredPayloadBytes,
            SourceOwnership = moveSource is null ? null : moveSource.OwnsMoveKey,
        };
        _registrations.Add(core => (
            registration.Name,
            typeof(T),
            new RoutedCache<T>(
                core,
                registration,
                version,
                moveManaged: KeyMove?.Caches.Any(cache => cache.Name == registration.Name) == true,
                sourceClearAttested: _keyMove?.Builder.SharedSourceFenceAttested == true)));
        return this;
    }

    /// <summary>The adapter over the older client's invalidation channel: the router publishes every key write, delete and clear on it and evicts on what it receives. At most <paramref name="maxPendingPublishes"/> adapter calls are in flight; a publish beyond that is dropped and counted.</summary>
    public RouterBuilder UseChannelBridge(IChannelBridge bridge, int maxPendingPublishes = 16)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxPendingPublishes, 1);
        Bridge = bridge ?? throw new ArgumentNullException(nameof(bridge));
        BridgeMaxPending = maxPendingPublishes;
        return this;
    }

    /// <summary>Lets router nodes and nodes that use a direct <see cref="ICache{T}"/> of the same value type evict each other's local copies, as in a rolling deploy that mixes them: each string cache also publishes its key events and clears on the topic such a direct cache uses, and listens to it. Off by default: the router uses its own topics only.</summary>
    /// <param name="topicKeys">The topic key strategy the direct caches use; null for the default strategy with the router stack's key separator.</param>
    public RouterBuilder UseDirectPeerTopics(ITopicKeyStrategy? topicKeys = null)
    {
        DirectPeerTopics = true;
        DirectTopicKeys = topicKeys;
        return this;
    }

    /// <summary>Lists a cache that stays on the application's own client, outside the router: one the library cannot match, such as a lock or another primitive the two stacks implement differently, or a map cache with field semantics the library does not keep. The startup log names it, and asking the router for it fails with <paramref name="reason"/>.</summary>
    public RouterBuilder Exclude(string cacheName, string reason)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(cacheName);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (_names.Contains(cacheName))
        {
            throw new ArgumentException($"Cache '{cacheName}' is registered, so it cannot also be excluded.", nameof(cacheName));
        }

        if (!_excluded.TryAdd(cacheName, reason))
        {
            throw new ArgumentException($"Cache '{cacheName}' is already excluded.", nameof(cacheName));
        }

        return this;
    }

    /// <summary>Registers a hash cache: <see cref="IRouter.GetHash{T}"/> returns it. It has no local copy yet, so <see cref="RouterHashCacheRegistration{T}.LocalCap"/> must be zero.</summary>
    public RouterBuilder AddHash<T>(RouterHashCacheRegistration<T> registration)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Name);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Group);
        registration = registration.WithReservedKeys(_reserved);
        RouterGroupNames.ThrowIfInvalid(registration.Group, nameof(registration));
        RequireSourceChoice(registration.WithoutSource, registration.Source is not null, registration.Name, nameof(registration));
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(registration.PendingWindow, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(registration.PendingWindow, LibrarySettleBound.Horizon);
        if (registration.LocalCap != TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(registration), registration.LocalCap, $"The hash cache '{registration.Name}' has no local tier yet, so its LocalCap must be zero.");
        }

        if (registration.MaxHashFields is < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(registration), registration.MaxHashFields, $"The hash cache '{registration.Name}' needs MaxHashFields of at least one, or none.");
        }

        if (registration.DefaultExpiry <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(registration), registration.DefaultExpiry, "The default hash lifetime must be positive.");
        }

        if (_excluded.ContainsKey(registration.Name))
        {
            throw new ArgumentException($"Cache '{registration.Name}' is listed as excluded, so it cannot also be registered.", nameof(registration));
        }

        var (version, previous) = ReadVersions(registration.Version, registration.PreviousVersion, registration.StandardKeyFormat, registration.Parts, registration.RedisKey, registration.Name, nameof(registration));
        if (!_names.Add(registration.Name))
        {
            throw new ArgumentException($"A cache named '{registration.Name}' is already registered.", nameof(registration));
        }

        _hashNames.Add(registration.Name);
        if (registration.MaxHashFields is { } maxFields)
        {
            _hashMaxFields[registration.Name] = maxFields;
        }

        if (registration.WithoutSource)
        {
            _sourcelessGroups.Add(registration.Group);
        }

        _routed[registration.Name] = new RoutedEntry(registration.Group, registration.RedisKey, version, previous, registration.StandardKeyFormat, registration.Parts) { Sourceless = registration.WithoutSource };
        _registrations.Add(core => (registration.Name, typeof(IHashCache<T>), new RoutedHashCache<T>(core, registration, version)));
        return this;
    }

    /// <summary>Registers a set cache: <see cref="IRouter.GetSet"/> returns it. Its keys move by the drain switch and are never copied, so its group's moves need Redis scripting.</summary>
    public RouterBuilder AddSet(RouterSetCacheRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentNullException.ThrowIfNull(registration.Cache);
        registration = RegisterSet(registration);
        _setCaches[registration.Name] = registration.Cache!;
        _registrations.Add(core => (registration.Name, typeof(ISetCache), new RoutedSetCache(core, registration, Moves(registration.Name), InstanceMoveGroups.Contains(registration.Group) || WaitsForLibrary(registration))));
        return this;
    }

    /// <summary>Registers a set cache that <paramref name="cache"/> builds from the container when the router is created, with no <see cref="RouterSetCacheRegistration.Cache"/>; one a key move group names must be the Redis-only <see cref="RedisSetCache"/>, or the router is not created.</summary>
    public RouterBuilder AddSet(RouterSetCacheRegistration registration, Func<IServiceProvider, ISetCache> cache)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ArgumentNullException.ThrowIfNull(cache);
        if (registration.Cache is not null)
        {
            throw new ArgumentException($"Set cache '{registration.Name}' gives both a Cache and a factory; give one of them.", nameof(registration));
        }

        registration = RegisterSet(registration);
        _setFactories[registration.Name] = cache;
        _registrations.Add(core => (registration.Name, typeof(ISetCache), new RoutedSetCache(core, registration.With(ResolvedSet(registration.Name)), Moves(registration.Name), InstanceMoveGroups.Contains(registration.Group) || WaitsForLibrary(registration.With(ResolvedSet(registration.Name))))));
        return this;
    }

    /// <summary>A live setting polled in the background, every 2 seconds unless set: true puts every call on the source path, and it wins over <see cref="UseLibraryWhen"/>; a read that fails keeps the last value, and a setting never read counts as bypass.</summary>
    public RouterBuilder UseBypassWhen(Func<CancellationToken, ValueTask<bool>> flag, TimeSpan? pollInterval = null)
    {
        ArgumentNullException.ThrowIfNull(flag);
        BypassFlag = flag;
        BypassPollInterval = Positive(pollInterval, DefaultBypassPollInterval, nameof(pollInterval));
        return this;
    }

    /// <summary>Names this process in the router's source identity; without it the process id and a random part are used.</summary>
    public RouterBuilder UseNodeIdentity(string processId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(processId);
        if (processId.Length > 64 || !processId.All(character => char.IsAsciiLetterOrDigit(character) || character is '.' or '-' or '_'))
        {
            throw new ArgumentException("The identity holds letters, digits, dot, dash and underscore only, at most 64 characters.", nameof(processId));
        }

        NodeIdentity = processId;
        return this;
    }

    /// <summary>The entries the router's streams keep (<c>XADD MAXLEN ~</c>), which replaces <c>Broadcast:RedisStreams:MaxLength</c> in the router's configuration section; by default that value, else 2,048. A node that falls behind the trimmed window clears its local tier for the cache. The application's own streams are not affected, except with <see cref="UseDirectPeerTopics"/>: the router then writes the direct caches' streams too, trims them at this length, and applies no default of its own.</summary>
    public RouterBuilder UseStreamMaxLength(long maxLength)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxLength, 1);
        StreamMaxLength = maxLength;
        return this;
    }

    /// <summary>The longest a source-path call runs, which bounds a mode change's waits; by default the source client's timeout (the larger of its sync and async timeouts, at most 30 seconds) with <see cref="UseSourceConnection"/>, else 30 seconds.</summary>
    public RouterBuilder UseSourceTimeout(TimeSpan timeout)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        SourceTimeout = timeout;
        return this;
    }

    /// <summary>The predicate takes a group name and answers true for the library path; it is polled for every group in the background, every 30 seconds unless set, and a call reads the last answer. A read that fails keeps the last answer; a group never read takes the source path.</summary>
    public RouterBuilder UseLibraryWhen(Func<string, CancellationToken, ValueTask<bool>> predicate, TimeSpan? pollInterval = null)
    {
        LibraryPredicate = predicate ?? throw new ArgumentNullException(nameof(predicate));
        LibraryPollInterval = Positive(pollInterval, DefaultGroupPollInterval, nameof(pollInterval));
        return this;
    }

    /// <summary>Sets the live predicate that moves groups off the source path, polled in the background every 2 seconds unless set. A format write can record the switch once every node has cut over.</summary>
    /// <remarks>A cutover may be turned off only before its switch is recorded, so a long interval lets a node keep acknowledging a cutover that was turned off. A read that fails keeps the last answer; a group never read stays as it was.</remarks>
    public RouterBuilder UseCutoverWhen(Func<string, CancellationToken, ValueTask<bool>> cutOver, TimeSpan? pollInterval = null)
    {
        CutoverPredicate = cutOver ?? throw new ArgumentNullException(nameof(cutOver));
        CutoverPollInterval = Positive(pollInterval, DefaultCutoverPollInterval, nameof(pollInterval));
        return this;
    }

    /// <summary>Optional: the serializer of the older client's value envelope, which the in-place keys hold; without it they hold the library's own format. It must never start a value with a format header byte, and a write that does fails.</summary>
    public RouterBuilder UseEnvelope(ISerializerProxy<byte[]> envelope)
    {
        Envelope = envelope ?? throw new ArgumentNullException(nameof(envelope));
        return this;
    }

    /// <summary>Registers value serializers, such as MessagePack, in the router's own stack, so the stack reads them and advertises them in the node list.</summary>
    /// <remarks>Needed by <see cref="UseWriteFormatWhen"/>. The stack is separate from the application's, so a serializer registered there is not seen by the router.</remarks>
    public RouterBuilder UseValueSerializers(Action<ICachingBuilder> register)
    {
        ValueSerializers = register ?? throw new ArgumentNullException(nameof(register));
        return this;
    }

    /// <summary>A live setting polled in the background, every 30 seconds unless set, and read from its cache on every library write: the group's value format, <c>"messagepack"</c>, <c>"json"</c> or null for <c>"json"</c>.</summary>
    /// <remarks>
    /// <c>"json"</c> writes the older client's envelope, or the library's own JSON without one. <c>"messagepack"</c> writes MessagePack only while the group is cut over, acknowledged and switched, every node reads it, and the gate over the groups that ask for it is open; until then the group writes the envelope. Setting it back to <c>"json"</c> downgrades at once, and the group never returns to the older client.
    /// A read that fails keeps the last answer; a group never read, or an answer that is not one of these names, writes the envelope. Needs <see cref="UseCutoverWhen"/> and <see cref="UseValueSerializers"/>.
    /// </remarks>
    public RouterBuilder UseWriteFormatWhen(Func<string, CancellationToken, ValueTask<string?>> format, TimeSpan? pollInterval = null)
    {
        WriteFormatPredicate = format ?? throw new ArgumentNullException(nameof(format));
        WriteFormatPollInterval = Positive(pollInterval, DefaultGroupPollInterval, nameof(pollInterval));
        return this;
    }

    /// <summary>Wires the settings from one string flag getter, <c>(key, default, token)</c>, as <see cref="KeyMove.StringFlagStageSource"/> takes it; the default passed is empty. Each setting with a key is registered as its own method does, with its default interval.</summary>
    /// <remarks>
    /// <paramref name="keys"/> changes the keys, see <see cref="RouterFlagKeys"/>. The bool settings read <c>true</c> or <c>false</c>, ignoring case and surrounding whitespace; any other answer, null and empty included, is a failed read,
    /// so the last good value stands. A key template of a per-group setting (<c>Library</c>, <c>Cutover</c>, <c>WriteFormat</c>) must hold <c>{group}</c>: one flag for every group is not what a per-group setting means, so a template without it is refused.
    /// </remarks>
    public RouterBuilder UseFlags(Func<string, string, CancellationToken, ValueTask<string?>> getString, Action<RouterFlagKeys>? keys = null)
    {
        ArgumentNullException.ThrowIfNull(getString);
        var names = new RouterFlagKeys();
        keys?.Invoke(names);
        var problem = KeyProblem(names.Bypass, nameof(RouterFlagKeys.Bypass), perGroup: false)
            ?? KeyProblem(names.Library, nameof(RouterFlagKeys.Library), perGroup: true)
            ?? KeyProblem(names.Cutover, nameof(RouterFlagKeys.Cutover), perGroup: true)
            ?? KeyProblem(names.WriteFormat, nameof(RouterFlagKeys.WriteFormat), perGroup: true);
        if (problem is not null)
        {
            throw new ArgumentException(problem, nameof(keys));
        }

        if (names.Bypass is { } bypass)
        {
            UseBypassWhen(async token => ParseFlag(bypass, await getString(bypass, string.Empty, token).ConfigureAwait(false)));
        }

        if (names.Library is { } library)
        {
            UseLibraryWhen(async (group, token) => ParseFlag(library, await getString(KeyOf(library, group), string.Empty, token).ConfigureAwait(false)));
        }

        if (names.Cutover is { } cutover)
        {
            UseCutoverWhen(async (group, token) => ParseFlag(cutover, await getString(KeyOf(cutover, group), string.Empty, token).ConfigureAwait(false)));
        }

        if (names.WriteFormat is { } format)
        {
            UseWriteFormatWhen((group, token) => getString(KeyOf(format, group), string.Empty, token));
        }

        return this;
    }

    /// <summary>The longest a library write can stay in flight after its caller stopped waiting, which replaces the bound derived from the connection's configuration; at most one day.</summary>
    public RouterBuilder UseLibrarySettleBound(TimeSpan bound)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(bound, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(bound, LibrarySettleBound.Horizon);
        SettleBound = bound;
        return this;
    }

    /// <summary>The source client's database, returned at once and with no key prefix of its own. It carries the router's node advertisement while the library is down and deletes other live versions' in-place keys when the source handles a delete while the stamp is pending. With <see cref="UseInstanceMove"/> the database belongs to the move's source instance, so it does not carry the node advertisement: the router's node entry, its cutover records and its stream reader check go through the library's connection, and the entry is not kept while that connection is down. A cache of the instance move has no versions, so the delete of other versions' keys never runs for it. A versioned cache of a group outside the move still deletes through this database while its stamp is pending, and the connection still sets the source timeout.</summary>
    public RouterBuilder UseSourceConnection(Func<IDatabase> database)
    {
        SourceDatabase = database ?? throw new ArgumentNullException(nameof(database));
        return this;
    }

    /// <summary>Registers key move groups and caches with their traits and key maps; without it nothing of key move runs and nothing of it is advertised.</summary>
    public RouterBuilder UseKeyMove(IMigrationStageSource stageSource, Action<KeyMoveBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(stageSource);
        ArgumentNullException.ThrowIfNull(configure);
        RefuseSecondMove();
        var builder = new KeyMoveBuilder();
        configure(builder);
        _keyMove = (stageSource, builder);
        return this;
    }

    /// <summary>Registers the groups and caches of an instance move from <see cref="InstanceMoveOptions.Source"/> to this router's connection, as <see cref="UseKeyMove"/> registers a key move; a router runs one of them.</summary>
    public RouterBuilder UseInstanceMove(InstanceMoveOptions options, Action<KeyMoveBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(options.Groups);
        ArgumentNullException.ThrowIfNull(configure);
        RefuseSecondMove();

        // The shape only; the reads of both sides are checked once the router is built.
        var move = options.ToSpec();
        move.Validate(RedisReadFrom.Master, RedisReadFrom.Master, keyMoveConfigured: false);
        var builder = new KeyMoveBuilder();
        configure(builder);
        _keyMove = (move.StageSource, builder);
        InstanceMove = move;
        InstanceMoveGroups.UnionWith(move.Groups);
        return this;
    }

    /// <summary>Registers the pick this process made before it built its container. The router refuses a registration of the other move or one that names other values than the pick read by, and its own node entry then replaces the one the pick keeps.</summary>
    public RouterBuilder UseMoveModePick(MoveModePick pick)
    {
        ArgumentNullException.ThrowIfNull(pick);
        if (ModePick is not null)
        {
            throw new InvalidOperationException("The router already has a move mode pick.");
        }

        ModePick = pick;
        return this;
    }

    /// <summary>The groups of the registered caches, which the per-group settings are polled for.</summary>
    internal IReadOnlyList<string> ListGroups() => [.. _routed.Values.Select(entry => entry.Group).Distinct(StringComparer.Ordinal)];

    /// <summary>From now on a routed cache whose key map gives a key that starts with <paramref name="prefix"/> fails with an <see cref="InvalidOperationException"/> instead of reaching Redis: the stack's own maintainer keeps its lock and quarantine hashes there.</summary>
    internal void ReserveKeys(string? prefix) => _reserved.Reserve(prefix);

    // A set with no Redis behind it never reaches the destination, so only a Redis-backed one waits for the start check.
    internal bool WaitsForLibrary(RouterSetCacheRegistration registration) => SetsWaitForLibrary && registration.Cache is { } cache && SetKeyspaceCheck.BackingConnectorOf(cache) is not null;

    /// <summary>The set caches no move touches, with the key map each is registered under: the ones the router never maps keys for, which can only be checked as a whole.</summary>
    internal IReadOnlyList<(string Name, ISetCache Cache)> NonMovingSets() =>
        [.. _setCaches.Where(set => !Moves(set.Key) && !InstanceMoveGroups.Contains(_routed[set.Key].Group)).Select(set => (set.Key, set.Value))];

    internal RouterBuilder UseKeyMoveSetup(KeyMoveSetup setup)
    {
        KeyMove = setup ?? throw new ArgumentNullException(nameof(setup));
        return this;
    }

    /// <summary>Checks the key move registration against the router's and builds its setup; null when none was given.</summary>
    /// <param name="deferPlacement">Skips the checks that read a pattern or a key against the library prefix, which depend on the application's key layout; <see cref="PlaceKeyMove"/> runs them once it is known.</param>
    internal KeyMoveSetup? BuildKeyMove(bool deferPlacement = false)
    {
        if (_keyMove is { } given)
        {
            KeyMove = given.Builder.Build(given.Stages, _routed, VersionOf, _hashNames, _setNames, InstanceMove is null ? null : InstanceMoveGroups, _hashMaxFields, deferPlacement: deferPlacement);
        }

        if (KeyMove?.Caches.FirstOrDefault(cache => _routed.TryGetValue(cache.Name, out var entry) && entry is { SourceOwnsLayout: true, SourceKeyKind: null }) is { } sourceCache)
        {
            throw new NotSupportedException($"Cache '{sourceCache.Name}' uses an in-place source and cannot join a key move.");
        }

        RequireRedisSets();
        return KeyMove;
    }

    /// <summary>Builds the key move registration again for the application's key layout, with every check the registration time deferred. Null keeps the library prefix leading.</summary>
    internal void PlaceKeyMove(KeyComposer? composer, IReadOnlyDictionary<string, KeyComposer>? composers = null)
    {
        if (_keyMove is { } given)
        {
            KeyMove = given.Builder.Build(given.Stages, _routed, VersionOf, _hashNames, _setNames, InstanceMove is null ? null : InstanceMoveGroups, _hashMaxFields, composer, composers: composers);
        }
    }

    /// <summary>Binds the builder to the service provider that resolves the router. A builder serves one: its sets, assertions and reserved keys are kept on it, so a second provider would replace what the first one's router runs on.</summary>
    /// <exception cref="InvalidOperationException">A different service provider is already bound.</exception>
    /// <exception cref="Exception">A different service provider asks after the creation failed (see <see cref="RememberFailure"/>): the exception of that failure again.</exception>
    internal void BindTo(IServiceProvider services)
    {
        lock (_bindGate)
        {
            if (_boundTo is not null && !ReferenceEquals(_boundTo, services))
            {
                // Some containers do not keep a failed singleton and call the factory again, with another provider object: that call must show the error, not the one-provider refusal that hides it.
                _failure?.Throw();

                throw new InvalidOperationException("A caching router registration serves one service provider: build a new service collection, and register the router in it, for each provider.");
            }

            _boundTo = services;
        }
    }

    /// <summary>Keeps the exception that failed the creation of the router, with its stack, for <see cref="BindTo"/> to throw again when a different provider asks. The bound provider may try again, and a later failure replaces this one.</summary>
    internal void RememberFailure(Exception failure)
    {
        lock (_bindGate)
        {
            _failure = ExceptionDispatchInfo.Capture(failure);
        }
    }

    /// <summary>Drops the remembered failure once a creation succeeds: a different provider is then refused as the one-provider rule says.</summary>
    internal void ForgetFailure()
    {
        lock (_bindGate)
        {
            _failure = null;
        }
    }

    /// <summary>The set cache registered under a name, once it is built; null before a factory-built one is.</summary>
    internal ISetCache? SetCacheOf(string name) => _setCaches.GetValueOrDefault(name);

    /// <summary>Builds the set caches registered with a factory (once) and checks them as <see cref="BuildKeyMove"/> checks the others; the router is created only after. </summary>
    internal void ResolveSets(IServiceProvider services)
    {
        foreach (var (name, factory) in _setFactories)
        {
            if (_setCaches.ContainsKey(name))
            {
                continue;
            }

            _setCaches[name] = factory(services) ?? throw new InvalidOperationException($"The factory of set cache '{name}' returned no cache.");
        }

        RequireRedisSets();
    }

    private static string SourceLayoutValidation(string write, string match, string parameterName)
    {
        ValidateSourceScript(write, parameterName);
        ValidateSourceScript(match, parameterName);
        return MoveScripts.SourceLayout.ValidationScript(write, match);
    }

    private static void ValidateSourceScript(string script, string parameterName)
    {
        if (script is null)
        {
            throw new ArgumentNullException(parameterName);
        }

        if (string.IsNullOrWhiteSpace(script))
        {
            throw new ArgumentException("The value cannot be an empty string or composed entirely of whitespace.", parameterName);
        }
    }

    private static string KeyOf(string template, string group) => template.Replace(RouterFlagKeys.GroupPlaceholder, group, StringComparison.Ordinal);

    private static bool ParseFlag(string key, string? answer) =>
        bool.TryParse(answer, out var value) ? value : throw new InvalidOperationException($"The flag '{key}' is not true or false.");

    private static string? KeyProblem(string? key, string setting, bool perGroup)
    {
        if (key is null)
        {
            return null;
        }

        if (string.IsNullOrWhiteSpace(key))
        {
            return $"The key of {setting} is empty; use null to leave it unset.";
        }

        return perGroup && !key.Contains(RouterFlagKeys.GroupPlaceholder, StringComparison.Ordinal)
            ? $"The key of {setting} must hold {RouterFlagKeys.GroupPlaceholder}: it is a per-group setting, and one flag for every group is not what it means."
            : null;
    }

    private static TimeSpan Positive(TimeSpan? interval, TimeSpan fallback, string paramName)
    {
        if (interval is not { } given)
        {
            return fallback;
        }

        return given > TimeSpan.Zero ? given : throw new ArgumentOutOfRangeException(paramName, given, "The poll interval must be positive.");
    }

    /// <summary>A cache with no source says so: a forgotten source must not compile into a cache that misses on every source path.</summary>
    private static void RequireSourceChoice(bool withoutSource, bool hasSource, string name, string parameterName)
    {
        if (withoutSource && hasSource)
        {
            throw new ArgumentException($"Cache '{name}' sets WithoutSource and a Source; set one of them.", parameterName);
        }

        if (!withoutSource && !hasSource)
        {
            throw new ArgumentException($"Cache '{name}' has no Source. Set the Source, or set WithoutSource to register it with no source, for a group whose keys have moved.", parameterName);
        }
    }

    private static bool IsVersionText(string version) => !string.IsNullOrWhiteSpace(version) && version.AsSpan().IndexOfAny(ForbiddenVersionCharacters) < 0;

    private void RefuseSecondMove()
    {
        if (_keyMove is not null)
        {
            throw new InvalidOperationException("UseKeyMove or UseInstanceMove was already called; a router runs one move, with every group and cache in one call.");
        }
    }

    // A versioned cache maps every version to its key through its format, which must give the router's own key for its own version.
    private (string? Version, string? Previous) ReadVersions(Func<string>? provider, string? previous, IStandardKeyFormat? format, StandardKeyParts parts, Func<string, string> redisKey, string name, string parameterName)
    {
        var version = ReadVersion(provider, name, parameterName);
        if (version is null)
        {
            return previous is null && format is null && parts == StandardKeyParts.None
                ? (null, null)
                : throw new ArgumentException($"Cache '{name}' sets PreviousVersion, StandardKeyFormat or Parts but no Version.", parameterName);
        }

        if (format is null)
        {
            throw new ArgumentException($"Cache '{name}' has a Version, so it needs a StandardKeyFormat with a 'version' part: a delete reaches the keys of every live version.", parameterName);
        }

        if (previous is not null && (previous == version || !StandardKeyParts.IsValidValue(previous)))
        {
            throw new ArgumentException($"The PreviousVersion of cache '{name}' must differ from its Version and have 1–64 characters from [A-Za-z0-9._-].", parameterName);
        }

        _ = VersionedRedisKeys.Create(format, parts, version, redisKey, name, parameterName);
        return (version, previous);
    }

    private RouterSetCacheRegistration RegisterSet(RouterSetCacheRegistration registration)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Name);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.Group);
        RouterGroupNames.ThrowIfInvalid(registration.Group, nameof(registration));
        ArgumentNullException.ThrowIfNull(registration.RedisKey);
        registration = registration.WithReservedKeys(_reserved);
        if (_excluded.ContainsKey(registration.Name))
        {
            throw new ArgumentException($"Cache '{registration.Name}' is listed as excluded, so it cannot also be registered.", nameof(registration));
        }

        if (!_names.Add(registration.Name))
        {
            throw new ArgumentException($"A cache named '{registration.Name}' is already registered.", nameof(registration));
        }

        _setNames.Add(registration.Name);
        _routed[registration.Name] = new RoutedEntry(registration.Group, registration.RedisKey, Version: null);
        return registration;
    }

    // The drain switch writes Redis itself, so a cache with a memory tier would keep members it no longer holds.
    private void RequireRedisSets()
    {
        if (KeyMove?.Caches.FirstOrDefault(cache => _setCaches.TryGetValue(cache.Name, out var set) && set is not RedisSetCache) is { } layered)
        {
            throw new NotSupportedException($"Set cache '{layered.Name}' joins a key move, so its cache must be the Redis-only RedisSetCache.");
        }
    }

    private ISetCache ResolvedSet(string name) =>
        _setCaches.GetValueOrDefault(name) ?? throw new InvalidOperationException($"Set cache '{name}' is built by its factory when the router is created, which has not happened.");

    // True when the key move setup names the cache, so it waits for the library to learn its group's state.
    private bool Moves(string name) => KeyMove?.Caches.Any(cache => string.Equals(cache.Name, name, StringComparison.Ordinal)) == true;

    private string? ReadVersion(Func<string>? provider, string name, string parameterName)
    {
        if (provider is null)
        {
            return null;
        }

        var version = VersionOf(provider) ?? throw new ArgumentException($"The version provider of cache '{name}' returned null.", parameterName);
        if (!IsVersionText(version))
        {
            throw new ArgumentException($"The version of cache '{name}' must be non-empty and hold no '@', '+', '=', braces or spaces.", parameterName);
        }

        return version;
    }

    private string? VersionOf(Func<string> provider)
    {
        if (!_versions.TryGetValue(provider, out var version))
        {
            version = provider();
            _versions.Add(provider, version);
        }

        return version;
    }
}
