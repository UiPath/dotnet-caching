using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Tells a process, before it builds its container, whether its router runs the key moves or the instance move that follows them.</summary>
/// <remarks>
/// Give it to the router with <see cref="RouterBuilder.UseMoveModePick"/> and dispose it after the host has stopped: until the router has its own entry in the node list of the source instance,
/// the pick keeps one there for it, so the instance move does not start beside a process that comes up with the key move.
/// </remarks>
public sealed partial class MoveModePick : IAsyncDisposable
{
    private const string NodeEntry = "the entry of this process in the node list on the source instance";
    private static readonly TimeSpan ReplyBound = TimeSpan.FromSeconds(5);
    private static readonly CompositeFormat Undecided = CompositeFormat.Parse(
        "The process cannot tell whether its router must run the key move or the instance move, and must not start: after {0} there was no complete answer from {1}.");

    private readonly MoveModePickOptions _options;
    private readonly NodeSettings _settings;
    private readonly MovePresence? _presence;

    private MoveModePick(MoveMode mode, MoveModePickOptions options, NodeSettings settings, string processId, MovePresence? presence)
    {
        Mode = mode;
        _options = options;
        _settings = settings;
        ProcessId = processId;
        _presence = presence;
    }

    /// <summary>The move to register the router with.</summary>
    public MoveMode Mode { get; }

    internal string ProcessId { get; }

    /// <summary>
    /// Reads on both instances how far the moves of the application are. The instance move is picked as soon as one record shows it began or that every listed group closed its key move;
    /// the key move only when every record was read, with the process in the node list, and none shows that.
    /// </summary>
    /// <remarks>
    /// One read decides, with no wait, unless the key move would be picked while the node list holds a router that has not left and may run the instance move. Then the pick reads again once a start
    /// that router could have approved without seeing this process is over: after 1 minute, or the router's <c>Redis:FormatNegotiation:LivenessWindow</c> when that is shorter, and 2 seconds more, 62 seconds by default.
    /// An instance that does not answer adds about <see cref="MoveModePickOptions.ReadLimit"/>, so a start takes at most about 110 seconds by default.
    /// </remarks>
    /// <exception cref="MoveModePickException">A record stayed unread for <see cref="MoveModePickOptions.ReadLimit"/>. The process must not start with either move.</exception>
    public static Task<MoveModePick> StartAsync(MoveModePickOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        LibraryVersions.Verify();
        return StartCoreAsync(options, cancellationToken);
    }

    /// <summary>Removes the entry the pick keeps in the node list, unless the router's own entry replaced it.</summary>
    public ValueTask DisposeAsync() => _presence?.DisposeAsync() ?? ValueTask.CompletedTask;

    /// <summary>The router's own entry was written, which ends the one of the pick.</summary>
    internal void HandOver(string routerField, ILogger logger) => _presence?.HandOver(routerField, logger);

    /// <summary>Refuses a router registered with the other move, or with values the pick did not read by.</summary>
    internal void RequireRegistration(RouterBuilder builder, IConfigurationSection section)
    {
        if (builder.KeyMove is not { Groups.Count: > 0 } move)
        {
            throw new InvalidOperationException($"The move mode pick is {Mode}, but the router registers no move.");
        }

        var registered = builder.InstanceMove is null ? MoveMode.KeyMove : MoveMode.InstanceMove;
        if (registered != Mode)
        {
            throw new InvalidOperationException($"The move mode pick is {Mode}, but the router is registered with {(registered == MoveMode.KeyMove ? nameof(RouterBuilder.UseKeyMove) : nameof(RouterBuilder.UseInstanceMove))}.");
        }

        Require(_options.Destination is null || NodeSettings.Read(section) == _settings, "Separator or Redis:FormatNegotiation");
        Require(move.LibraryPrefix == _options.LibraryKeyPrefix, "library key prefix");
        if (builder.InstanceMove is { } instance)
        {
            Require(ReferenceEquals(instance.Source, _options.Source), "source of the instance move");
            Require(instance.Destination is null || ReferenceEquals(instance.Destination, _options.Destination), "destination of the instance move");
            Require(instance.Groups.ToHashSet(StringComparer.Ordinal).SetEquals(_options.Groups), "group list of the instance move");
        }
    }

    /// <summary>What only the built container knows: the name the application's claims are kept under.</summary>
    internal void RequireRunning(string? keyNamespace)
    {
        ObjectDisposedException.ThrowIf(_presence is { Disposed: true }, this);
        Require(string.Equals(keyNamespace, _options.KeyNamespace, StringComparison.OrdinalIgnoreCase), "KeyNamespace");
    }

    private static void Require(bool same, string what)
    {
        if (!same)
        {
            throw new InvalidOperationException($"The move mode pick was made with another {what} than the router is registered with.");
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task<MoveModePick> StartCoreAsync(MoveModePickOptions options, CancellationToken cancellationToken)
    {
        Validate(options);
        var section = SectionOf(options);
        var settings = NodeSettings.Read(section);
        var processId = RouterServiceCollectionExtensions.NewProcessId();
        if (options.Destination is not { } destination)
        {
            return new MoveModePick(MoveMode.KeyMove, options, settings, processId, presence: null);
        }

        if (settings.Interval <= TimeSpan.Zero || settings.Liveness <= TimeSpan.Zero)
        {
            throw new InvalidOperationException("The move mode pick needs a positive AdvertiseInterval and LivenessWindow in the router's Redis:FormatNegotiation section.");
        }

        var bound = options.ReadLimit < ReplyBound ? options.ReadLimit : ReplyBound;
        var store = new RouterAdvertisementStore(AdvertisementSetup.SourceDatabase(options.Source), settings.NodeList);
        var presence = PresenceOf(options, store, section, settings, processId, bound);
        var reader = new MoveModeReader(options, destination, store, bound);
        try
        {
            // Every approval of a start holds a reading of both servers and of the node list, and ends with the first of them to age out.
            var approval = settings.Liveness < InstanceMoveGates.ReadingMaxAge ? settings.Liveness : InstanceMoveGates.ReadingMaxAge;
            var mode = await DecideAsync(options, reader, presence, approval + new StageDriverOptions().StepInterval, cancellationToken).ConfigureAwait(false);
            LogPicked(options.Logger ?? NullLogger.Instance, mode);
            if (mode == MoveMode.InstanceMove)
            {
                await presence.DisposeAsync().ConfigureAwait(false);
                return new MoveModePick(mode, options, settings, processId, presence: null);
            }
        }
        catch
        {
            await presence.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        presence.Keep();
        return new MoveModePick(MoveMode.KeyMove, options, settings, processId, presence);
    }

    private static void Validate(MoveModePickOptions options)
    {
        ArgumentNullException.ThrowIfNull(options.Source);
        ArgumentNullException.ThrowIfNull(options.Groups);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.KeyNamespace);
        ArgumentException.ThrowIfNullOrEmpty(options.LibraryKeyPrefix);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.ReadLimit, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.RetryPause, TimeSpan.Zero);
        if (options.Groups.Count == 0)
        {
            throw new InvalidOperationException("The move mode pick lists no group, so it cannot tell that every key move is done.");
        }

        foreach (var group in options.Groups)
        {
            MoveKeyNames.ValidateName(group, nameof(options.Groups));
        }

        if (ReferenceEquals(options.Source, options.Destination))
        {
            throw new InvalidOperationException("The source and destination of an instance move must use separate connectors.");
        }
    }

    private static IConfigurationSection SectionOf(MoveModePickOptions options) =>
        (options.Configuration ?? new ConfigurationBuilder().Build()).GetSection(options.SectionName);

    private static async Task<MoveMode> DecideAsync(MoveModePickOptions options, MoveModeReader reader, MovePresence presence, TimeSpan settle, CancellationToken cancellationToken)
    {
        var clock = options.TimeProvider;
        var begun = clock.GetTimestamp();
        var held = TimeSpan.Zero;
        var warned = false;
        while (true)
        {
            var listed = await presence.WriteAsync(cancellationToken).ConfigureAwait(false);
            var stood = presence.Stood;

            // An entry the instance lost has to stand for the whole time again, so the wait it was lost in counts as repeats.
            held = HeldBy(stood, held);
            var read = await reader.ReadAsync(FieldOf(presence, listed), cancellationToken).ConfigureAwait(false);
            if (read.InstanceMove)
            {
                return MoveMode.InstanceMove;
            }

            var answered = listed && read.Unread.Count == 0;

            // A leader claims the start before it takes the reading that approves it, so a start approved without this entry has its claim in a read made after the entry was written.
            // The wait beside a node that may lead covers a claim that was lost with a failover.
            if (answered && (!read.InstanceNode || stood >= settle))
            {
                return MoveMode.KeyMove;
            }

            var unread = UnreadOf(read, listed);
            var left = options.ReadLimit - (clock.GetElapsedTime(begun) - held);
            if (left <= TimeSpan.Zero)
            {
                throw new MoveModePickException(string.Format(CultureInfo.InvariantCulture, Undecided, options.ReadLimit, unread));
            }

            var pause = clock.GetTimestamp();
            if (answered)
            {
                LogWaits(options.Logger ?? NullLogger.Instance, settle);
                await presence.HoldAsync(settle, cancellationToken).ConfigureAwait(false);
                held += clock.GetElapsedTime(pause);
                continue;
            }

            if (!warned)
            {
                warned = true;
                LogUnread(options.Logger ?? NullLogger.Instance, unread);
            }

            await Task.Delay(TimeSpan.FromTicks(Math.Min(options.RetryPause.Ticks, left.Ticks)), clock, cancellationToken).ConfigureAwait(false);
        }
    }

    private static TimeSpan HeldBy(TimeSpan stood, TimeSpan held) => stood < held ? TimeSpan.Zero : held;

    private static string? FieldOf(MovePresence presence, bool listed) => listed ? presence.Field : null;

    private static string UnreadOf(MoveModeRead read, bool listed) =>
        listed && read.Unread.Count > 0 ? string.Join(", ", read.Unread) : string.Join(", ", [NodeEntry, .. read.Unread]);

    private static MovePresence PresenceOf(MoveModePickOptions options, RouterAdvertisementStore store, IConfigurationSection section, NodeSettings settings, string processId, TimeSpan bound)
    {
        var tokens = new List<string> { RouterAdvertisement.Starting };
        new ScopeTokens(ScopeTokens.For(options.KeyNamespace)).AddTo(tokens);
        var nodeId = RouterServiceCollectionExtensions.RouterIdentity(section, processId);
        return new MovePresence(
            store,
            nodeId,
            new RouterAdvertisement(nodeId, AdvertisementSetup.BuildVersion, tokens),
            settings.Interval,
            options.RetryPause,
            bound,
            options.TimeProvider);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "The router of this process must run the {Mode}.")]
    private static partial void LogPicked(ILogger logger, MoveMode mode);

    [LoggerMessage(Level = LogLevel.Information, Message = "A router that may run the instance move is in the node list on the source instance, so the pick of the key move is read again once this process has been listed for {Settle}.")]
    private static partial void LogWaits(ILogger logger, TimeSpan settle);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The move mode pick has no complete answer from {Records}; it reads again.")]
    private static partial void LogUnread(ILogger logger, string records);

    /// <summary>The settings of the router's section that decide where the entry of the pick is and how long an entry counts.</summary>
    private sealed record NodeSettings(string NodeList, TimeSpan Interval, TimeSpan Liveness)
    {
        public static NodeSettings Read(IConfigurationSection section)
        {
            var cache = new CacheOptions();
            section.Bind(cache);
            var negotiation = new FormatNegotiationOptions();
            section.GetSection("Redis:FormatNegotiation").Bind(negotiation);
            return new NodeSettings(AdvertisementSetup.NodeListOf(cache).ToString(), negotiation.AdvertiseInterval, negotiation.LivenessWindow);
        }
    }
}
