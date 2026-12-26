using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The per-key promotion (CAP, the snapshot of the source side, decode, encode, PUB, EXISTS, CMPDEL, and the capture-to-snapshot bound), shared by the read-through and the mover.</summary>
internal sealed class KeyPromotion<T>(KeyMoveClientParts<T> parts, IMoveSide<T> source, ISupersessionHandler? readThrough = null, bool reverse = false, IMoveSide<T>? reverseTarget = null)
    where T : class
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly KeyMoveClientParts<T> _p = parts ?? throw new ArgumentNullException(nameof(parts));
    private readonly IMoveSide<T> _source = source ?? throw new ArgumentNullException(nameof(source));
    private readonly KeyMoveOptions _options = parts.Options;
    private readonly ISupersessionHandler? _readThrough = readThrough;
    private readonly bool _reverse = reverse;
    private readonly IKeyMoveCodec<T> _target = reverse ? reverseTarget?.Codec ?? parts.InPlace : parts.Standard;
    private readonly IMoveSide<T>? _reverseTarget = reverseTarget;

    private long FenceTtlMs => (long)_options.FenceTtl.TotalMilliseconds;

    // A cached null on the standard side is the answer when that side caches nulls; on the in-place side it is a miss.
    public static PathRead<T> Interpret(KeyMoveSnap snap, IKeyMoveCodec<T> codec, bool authoritativeNull = false, bool movedSource = false)
    {
        if (snap.Kind != ReadOutcome.Found)
        {
            return PathRead<T>.Of(snap.Kind);
        }

        if (snap.SourceValue is SourceMoveValue<T> source)
        {
            return WithMoveToken(InterpretValidity(source.Value, source.Validity, snap.At), MoveSide.InPlace, snap.Bytes);
        }

        Decoded<T> decoded;
        try
        {
            decoded = codec.Decode(snap.Bytes ?? []);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return PathRead<T>.Of(ReadOutcome.Unreadable);
        }

        // A windowed frame is judged on a matched pair only: a snap that is not one transaction publishes no life and serves no value.
        if (decoded.StaleWindow is not null && !snap.Atomic)
        {
            return PathRead<T>.Of(ReadOutcome.Unavailable);
        }

        var cachedNull = decoded.Class == DecodeClass.Null && authoritativeNull && codec.EncodeNull() is not null;
        if (movedSource && decoded.StaleWindow is not null && (decoded.Value is not null || cachedNull) &&
            SourceMoveValue<T>.StandardValidity(snap, decoded) is { } validity)
        {
            return WithMoveToken(InterpretValidity(decoded.Value, validity, snap.At), MoveSide.Standard, snap.Bytes);
        }

        var life = MovedLife.Of(snap.TtlMs, snap.At, decoded);
        return decoded.Class switch
        {
            _ when life.Expired => PathRead<T>.Of(ReadOutcome.Absent),
            DecodeClass.Null when cachedNull && movedSource => new PathRead<T>(ReadOutcome.Found, null, Deadline(snap, life)),
            DecodeClass.Null when cachedNull => new PathRead<T>(ReadOutcome.Absent, null, null) { Stops = true },
            DecodeClass.Expired or DecodeClass.Null => PathRead<T>.Of(ReadOutcome.Absent),
            DecodeClass.Unreadable => PathRead<T>.Of(ReadOutcome.Unreadable),
            _ when decoded.Value is null => PathRead<T>.Of(ReadOutcome.Unreadable),
            _ => new PathRead<T>(ReadOutcome.Found, decoded.Value, Deadline(snap, life), decoded.StaleWindow is not null),
        };
    }

    public async ValueTask<KeyMoveSnap> SnapAsync(string key, bool replica, SchedulePointStep step, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_p.Plane.Data is not { } data || !data.IsConnected())
        {
            return KeyMoveSnap.Of(ReadOutcome.Unavailable);
        }

        await At(step).ConfigureAwait(false);
        try
        {
            var read = await data.Db.StringGetWithExpiryAsync(key, replica ? CommandFlags.PreferReplica : Master).ConfigureAwait(false);
            if (read.Value.IsNull)
            {
                return KeyMoveSnap.Of(ReadOutcome.Absent);
            }

            var bytes = (byte[]?)read.Value ?? [];

            // The value and the TTL of a windowed frame are read again together, and only that second snap is handed on.
            if (KeyMoveFrameRead.Needed(bytes))
            {
                return await KeyMoveFrameRead.AtomicSnapAsync(data.Db, key, _p.Clock).ConfigureAwait(false);
            }

            var ttl = read.Expiry is { } left ? (long)Math.Ceiling(left.TotalMilliseconds) : -1;
            return new KeyMoveSnap(ReadOutcome.Found, bytes, ttl, _p.Clock.GetUtcNow());
        }
        catch (RedisServerException ex) when (ex.Message.Contains("WRONGTYPE", StringComparison.OrdinalIgnoreCase))
        {
            return KeyMoveSnap.Of(ReadOutcome.Unreadable);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return KeyMoveSnap.Of(ReadOutcome.Unavailable);
        }
    }

    public ValueTask<bool?> ExistsAsync(string key, SchedulePointStep step, CancellationToken cancellationToken) =>
        KeyExistence.ExistsAsync(_p.Plane, null, key, _p.Schedule, step, false, cancellationToken);

    /// <summary>Promotes <paramref name="key"/> under <paramref name="unit"/>, which the caller admitted and disposes.</summary>
    public ValueTask<PromotionResult<T>> RunAsync(string key, MoverFlavor? mover, AdmittedUnit unit, KeyMoveData data, int attempt, IMoveOwnership ownership, CancellationToken cancellationToken) =>
        MapsReverseTarget(key)
            ? RunAsync(NewRun(key, mover, unit, data, attempt, ownership), cancellationToken)
            : ValueTask.FromResult(PromotionResult<T>.Of(PromotionKind.Unmappable));

    /// <summary>The promotion of a write that replaces the whole value: a source that no read can serve is deleted instead.</summary>
    public ValueTask<PromotionResult<T>> RunForReplaceAsync(string key, AdmittedUnit unit, KeyMoveData data, int attempt, CancellationToken cancellationToken) =>
        MapsReverseTarget(key)
            ? RunAsync(NewRun(key, null, unit, data, attempt, AlwaysOwned.Instance) with { Replaces = true }, cancellationToken)
            : ValueTask.FromResult(PromotionResult<T>.Of(PromotionKind.Unmappable));

    /// <summary>Classifies <paramref name="key"/> as the mover would meet it, reading L and asking N whether it holds the key, and writes and counts nothing.</summary>
    public async ValueTask<DryRunProbe> ProbeAsync(string key, MoverFlavor mover, bool decode, CancellationToken cancellationToken)
    {
        var snap = await SourceSnapAsync(key, cancellationToken).ConfigureAwait(false);
        if (snap.Kind != ReadOutcome.Found)
        {
            return new DryRunProbe(UnfoundClass(snap.Kind), null, null);
        }

        var probe = decode
            ? await ProbeDecodedAsync(key, mover, snap, cancellationToken).ConfigureAwait(false)
            : ProbeStored(key, mover, snap);
        if (probe.Class != DryRunClasses.Movable)
        {
            return probe;
        }

        var exists = await ExistsAsync(_p.StandardKey(key), SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false);
        return exists switch
        {
            true => await DuplicateOfAsync(key, mover, snap, probe, decode, cancellationToken).ConfigureAwait(false),
            null => probe with { Class = DryRunClasses.Unavailable, EncodedBytes = null },
            false => probe,
        };
    }

    // Null for an always-owned caller, so the read-through's operations run exactly as they did.
    internal static Func<bool>? StillHeld(IMoveOwnership ownership) => ReferenceEquals(ownership, AlwaysOwned.Instance) ? null : () => ownership.StillHeld;

    // The life that a read gave a key can be over, counted from just before that read was sent; a key with no expiry never ends by itself.
    internal static bool CanHaveEnded(TimeProvider clock, long sent, long ttlMs) => ttlMs >= 0 && clock.GetElapsedTime(sent).TotalMilliseconds >= ttlMs;

    private static PathRead<T> WithMoveToken(PathRead<T> read, MoveSide side, byte[]? token) =>
        read.Stale is { } stale ? read with { Stale = stale with { MoveSide = side, MoveToken = token } } : read;

    private static PathRead<T> InterpretValidity(T? value, SourceValidity validity, DateTimeOffset now) =>
        SourceStaleCandidate<T>.Interpret(new PathRead<T>(ReadOutcome.Found, value, null, Uncached: true), validity, now, allowStale: true);

    private static MovedLife LayoutLife(KeyMoveSnap snap, SourceValidity validity)
    {
        var remaining = SourceMoveValue<T>.Remaining(validity, snap.At);
        var bounded = snap.TtlMs >= 0 && remaining >= 0 ? Math.Min(snap.TtlMs, remaining) : remaining;
        return new MovedLife(bounded == 0, bounded);
    }

    private static PathRead<T> PromotionRead(KeyMoveSnap snap, Decoded<T> decoded, MovedLife life, SourceValidity? validity)
    {
        if (validity is not null)
        {
            var side = snap.SourceValue is SourceMoveValue<T> ? MoveSide.InPlace : MoveSide.Standard;
            return WithMoveToken(InterpretValidity(decoded.Value, validity, snap.At), side, snap.Bytes);
        }

        return decoded.Class == DecodeClass.Null ? PathRead<T>.Of(ReadOutcome.Absent)
            : new PathRead<T>(ReadOutcome.Found, decoded.Value, Deadline(snap, life), decoded.StaleWindow is not null);
    }

    private static Decoded<T> Decode(IKeyMoveCodec<T> codec, KeyMoveSnap snap)
    {
        if (snap.SourceValue is SourceMoveValue<T> source)
        {
            return source.Value is { } value ? Decoded<T>.Of(value) : new Decoded<T>(DecodeClass.Null, null);
        }

        try
        {
            return codec.Decode(snap.Bytes ?? []);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return new Decoded<T>(DecodeClass.Unreadable, null);
        }
    }

    // The served deadline: the snap's instant plus the moved life; null for no expiry.
    private static DateTimeOffset? Deadline(KeyMoveSnap snap, MovedLife life) => life.TtlMs < 0 ? null : snap.At.AddMilliseconds(life.TtlMs);

    private static bool IsShort(long ttlMs, MoverFlavor mover) => ttlMs >= 0 && ttlMs < mover.MinTtl.TotalMilliseconds;

    private static string UnfoundClass(ReadOutcome kind) => kind switch
    {
        ReadOutcome.Absent => DryRunClasses.Absent,
        ReadOutcome.Unreadable => DryRunClasses.Unreadable,
        _ => DryRunClasses.Unavailable,
    };

    private static string SkippedClass(PromotionKind kind) => kind switch
    {
        PromotionKind.Expired => DryRunClasses.Expired,
        PromotionKind.TooLarge => DryRunClasses.TooLarge,
        PromotionKind.NullNotCached => DryRunClasses.NullNotCached,
        PromotionKind.Unreadable => DryRunClasses.Unreadable,
        PromotionKind.Unmappable => DryRunClasses.Unmappable,
        PromotionKind.ShortTtl => DryRunClasses.ShortTtl,
        _ => DryRunClasses.Unavailable,
    };

    private static bool IsUnreadableSource(in Decoded<T> decoded) =>
        decoded.Class == DecodeClass.Unreadable ||
        decoded is { Class: not (DecodeClass.Expired or DecodeClass.Null), Value: null };

    private PromotionRun NewRun(string key, MoverFlavor? mover, AdmittedUnit unit, KeyMoveData data, int attempt, IMoveOwnership ownership)
    {
        var target = _reverse ? _p.InPlaceKey(key) : _p.StandardKey(key);
        var fence = _reverse ? data.Names.ReverseFence(target) : data.Names.ForwardFence(target);
        return new PromotionRun(key, target, new FencedKeys(fence, target, data.Names.ControlFor(_p.Group, target)), mover, unit, data, attempt, ownership);
    }

    private ValueTask<PromotionResult<T>> RunAsync(PromotionRun run, CancellationToken cancellationToken) =>
        _p.SourceLayout is IClearableKeyMoveSource<T> clearable
            ? RunWithSourceFenceAsync(clearable, run, cancellationToken)
            : RunCoreAsync(run, cancellationToken);

    private async ValueTask<PromotionResult<T>> RunWithSourceFenceAsync(IClearableKeyMoveSource<T> source, PromotionRun run, CancellationToken cancellationToken)
    {
        await using var shared = await SourceMoveWriteAdmission.TryAcquireAsync(source, _p.Clock, _p.SourceTimeout, _p.SettleWithin(), wait: run.Mover is not null, cancellationToken).ConfigureAwait(false);
        if (shared is null)
        {
            return PromotionResult<T>.Of(run.Mover is null ? PromotionKind.SourceFenceBusy : PromotionKind.Unavailable);
        }

        var result = await RunCoreAsync(run, cancellationToken).ConfigureAwait(false);
        if (!result.UnconfirmedDelete)
        {
            shared.Settled();
        }

        return result;
    }

    private async ValueTask<PromotionResult<T>> RunCoreAsync(PromotionRun run, CancellationToken cancellationToken)
    {
        // The capture comes before the snapshot of L, never in parallel. The bound counts from before CAP is sent, so a delayed CAP reply counts.
        var events = run.Data.ConnectionEvents();
        var started = _p.Clock.GetTimestamp();
        var (capture, refused) = await CaptureAsync(run, cancellationToken).ConfigureAwait(false);
        if (refused is { } notCaptured)
        {
            return notCaptured;
        }

        var sent = _p.Clock.GetTimestamp();
        var snap = await SourceSnapAsync(run.Key, cancellationToken, run.Mover?.ObserveSourceTtl).ConfigureAwait(false) with { Sent = sent };
        var replied = _p.Clock.GetTimestamp();
        var (served, skipped, life) = await ReadSourceAsync(run, snap, cancellationToken).ConfigureAwait(false);
        if (skipped is { } skip)
        {
            return await SkipAsync(run, capture, snap, skip, cancellationToken).ConfigureAwait(false);
        }

        var uncached = served with { Uncached = true };
        if (AbandonReason(run.Data, events, started, replied, life.TtlMs) is { } reason)
        {
            return new PromotionResult<T>(PromotionKind.Abandoned, uncached, Reason: reason);
        }

        byte[] encoded;
        WriteLease lease;
        try
        {
            encoded = Encode(snap, served, out lease);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return await LeaveSourceAsync(run, capture, snap, new PromotionResult<T>(PromotionKind.Abandoned, uncached, Reason: "encode_failed"), cancellationToken).ConfigureAwait(false);
        }

        using var format = lease;
        var (drained, unpublished, sentBytes) = await PublishAsync(run, capture, encoded, life.TtlMs, uncached, snap, cancellationToken).ConfigureAwait(false);
        if (unpublished is { } stop)
        {
            return stop.Kind == PromotionKind.Expiring ? await LeaveSourceAsync(run, capture, snap, stop, cancellationToken).ConfigureAwait(false) : stop;
        }

        var (stopped, unconfirmed) = await DeleteSourceAsync(run, snap, cancellationToken).ConfigureAwait(false);
        var result = stopped ?? await CompletePromotionAsync(run, snap, served, drained, sentBytes, cancellationToken).ConfigureAwait(false);
        return result with { UnconfirmedDelete = unconfirmed };
    }

    private async ValueTask<PromotionResult<T>> CompletePromotionAsync(PromotionRun run, KeyMoveSnap snap, PathRead<T> served, bool drained, int bytes, CancellationToken token)
    {
        if (snap.SourceValue is SourceMoveValue<T> moved)
        {
            served = InterpretValidity(moved.Value, moved.Validity, _p.Clock.GetUtcNow());
            if (served.Stale is not null && run.Mover is null)
            {
                // Capture the standard row that a subsequent checked factory fill can replace.
                served = await ReadStandardAsync(run.Target, token).ConfigureAwait(false);
            }
        }

        return new PromotionResult<T>(drained ? PromotionKind.Drained : PromotionKind.Promoted, served, Bytes: bytes);
    }

    private bool MapsReverseTarget(string key) => _reverseTarget is not { Layout: not null } target || target.Maps(key);

    private byte[] Encode(KeyMoveSnap snap, PathRead<T> read, out WriteLease lease)
    {
        lease = default;
        var value = read.Stale?.Value ?? read.Value;
        if (_reverse && _p.SourceLayout is { } layout)
        {
            var decoded = Decode(_source.Codec, snap);
            var validity = SourceMoveValue<T>.StandardValidity(snap, decoded);
            return layout.EncodeMove(value, validity?.FreshUntil, decoded.PhysicalUntil ?? validity?.PhysicalUntil)
                ?? throw new InvalidOperationException("The move source could not encode the promoted value.");
        }

        return value is null ? _target.EncodeNull()! : _target.Encode(value, out lease);
    }

    private DryRunProbe ProbeStored(string key, MoverFlavor mover, KeyMoveSnap snap)
    {
        var bytes = snap.StoredBytes;
        var classification = bytes switch
        {
            var length when length > _options.MaxValueBytes => DryRunClasses.TooLarge,
            _ when !_source.Maps(key) => DryRunClasses.Unmappable,
            _ when IsShort(snap.TtlMs, mover) => DryRunClasses.ShortTtl,
            _ => DryRunClasses.Movable,
        };

        return new DryRunProbe(classification, bytes, null);
    }

    private async ValueTask<(Capture Capture, PromotionResult<T>? Refused)> CaptureAsync(PromotionRun run, CancellationToken cancellationToken)
    {
        await At(SchedulePointStep.Capture).ConfigureAwait(false);
        if (!await run.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
        {
            return (default, PromotionResult<T>.Of(PromotionKind.OwnershipLost));
        }

        Capture capture;
        try
        {
            capture = await run.Data.Scripts.CaptureAsync(run.Keys, run.Unit.Id, _p.CacheId, MoveScripts.NewNonce(), FenceTtlMs, MarkerField(run.Data, run.Key), StillHeld(run.Ownership)).ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return (default, PromotionResult<T>.Of(PromotionKind.OwnershipLost));
        }

        return (capture, await RefusedCaptureAsync(run, capture, cancellationToken).ConfigureAwait(false));
    }

    private async ValueTask<PromotionResult<T>?> RefusedCaptureAsync(PromotionRun run, Capture capture, CancellationToken cancellationToken)
    {
        if (capture.Code == MoveScripts.IdentityMismatch)
        {
            return new PromotionResult<T>(PromotionKind.IdentityAtCapture, Readmitted: run.Unit.Readmit());
        }

        if (capture.Code == MoveScripts.LiveSupersession && (run.Mover?.Supersession ?? _readThrough) is { } handler)
        {
            return await SupersededAsync(run, handler, capture.Marker, cancellationToken).ConfigureAwait(false);
        }

        if (!capture.Captured)
        {
            // The cache gate is closed (a Clear is running) or absent: a miss, with no hint.
            Count(RouterTelemetry.KeyMoveGateClosed);
            return PromotionResult<T>.Of(PromotionKind.GateClosed, ReadOutcome.Absent);
        }

        // A read-through serves the N that is there. The mover goes on, so that the L copy drains: its publish answers 2 and its compare-delete runs.
        // In reverse an L that exists is an older copy, which the publish replaces.
        if (capture.DestinationExists && run.Mover is null && !_reverse)
        {
            return PromotionResult<T>.Of(PromotionKind.StandardExists, await ReadStandardAsync(run.Target, cancellationToken).ConfigureAwait(false));
        }

        return null;
    }

    private async ValueTask<PromotionResult<T>> SupersededAsync(PromotionRun run, ISupersessionHandler handler, RedisValue marker, CancellationToken cancellationToken)
    {
        var action = await handler.OnSupersededAsync(new SupersededKey(_p.Group, _p.CacheId, run.Key, marker, run.Unit.Id), cancellationToken).ConfigureAwait(false);
        return action switch
        {
            SupersessionAction.Retry => new PromotionResult<T>(PromotionKind.SupersededRetry),
            SupersessionAction.Rerun => new PromotionResult<T>(PromotionKind.SupersededRerun, Readmitted: run.Unit.Readmit()),
            _ => new PromotionResult<T>(PromotionKind.Superseded),
        };
    }

    // Reads the snapshot of L into the value to serve and the life it moves with, or the result that ends the run before publishing. A cached null serves as a miss and goes on as the other side's null.
    private async ValueTask<(PathRead<T> Served, PromotionResult<T>? Skipped, MovedLife Life)> ReadSourceAsync(PromotionRun run, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        if (snap.Kind != ReadOutcome.Found)
        {
            return (default, Unfound(snap.Kind), default);
        }

        var decoded = Decode(_source.Codec, snap);

        // As Interpret: a windowed frame in a snap that is not one transaction moves nothing.
        if (decoded.StaleWindow is not null && !snap.Atomic)
        {
            return (default, Unfound(ReadOutcome.Unavailable), default);
        }

        var validity = ValidityOf(snap, decoded);
        // A frame past its logical expiration is expired before it is unreadable, so a read-through never drops it within its stale window.
        var life = validity is null ? MovedLife.Of(snap.TtlMs, snap.At, decoded) : LayoutLife(snap, validity);
        if (decoded.Class == DecodeClass.Expired || life.Expired)
        {
            return (default, PromotionResult<T>.Of(PromotionKind.Expired, ReadOutcome.Absent), default);
        }

        if (IsUnreadableSource(decoded))
        {
            return (default, await UnreadableSourceAsync(run, snap, cancellationToken).ConfigureAwait(false), life);
        }

        // Only forward read-through can drop an oversized value or a null the target cannot store.
        var isNull = decoded.Class == DecodeClass.Null;
        var passedOver = isNull && IsPassedOver(snap);
        var canPublishNull = isNull && !passedOver && _target.EncodeNull() is not null;
        if (isNull && !canPublishNull)
        {
            return (default, await UnpublishedNullAsync(run, snap, passedOver, cancellationToken).ConfigureAwait(false), life);
        }

        var served = PromotionRead(snap, decoded, life, validity);
        var classification = snap.SourcePayloadBytes > _options.MaxValueBytes ? DecodeClass.TooLarge : decoded.Class;
        var unmoved = Unmoved(run, life, classification, served);
        if (unmoved is { } stop && CanDropFromSource(run, classification, canPublishNull))
        {
            unmoved = await DroppedAsync(run, snap, stop, cancellationToken).ConfigureAwait(false);
        }

        return (served, unmoved, life);
    }

    // L is the value of a key whose N is passed over, so N is only removed. A write that replaces the key clears N itself, and a dry run changes nothing.
    private async ValueTask<PromotionResult<T>> UnpublishedNullAsync(PromotionRun run, KeyMoveSnap snap, bool passedOver, CancellationToken cancellationToken)
    {
        if (passedOver && !run.Replaces && !run.Quiet)
        {
            return await DroppedAsync(run, snap, PromotionResult<T>.Of(PromotionKind.Drained, ReadOutcome.Absent), cancellationToken).ConfigureAwait(false);
        }

        return CanDropFromSource(run, DecodeClass.Null, false)
            ? await DroppedAsync(run, snap, PromotionResult<T>.Of(PromotionKind.SourceAbsent), cancellationToken).ConfigureAwait(false)
            : PromotionResult<T>.Of(PromotionKind.NullNotCached);
    }

    // On the way back reads go past such an N to L. One in its stale window is not passed over: it is what a read is given.
    private bool IsPassedOver(KeyMoveSnap snap) =>
        _reverse && Interpret(snap, _source.Codec, authoritativeNull: true, movedSource: _p.SourceLayout is not null) is { FallsThrough: true, Stale: null };

    private SourceValidity? ValidityOf(KeyMoveSnap snap, Decoded<T> decoded)
    {
        if (snap.SourceValue is SourceMoveValue<T> moved)
        {
            return moved.Validity;
        }

        return _reverse && _p.SourceLayout is not null ? SourceMoveValue<T>.StandardValidity(snap, decoded) : null;
    }

    private PromotionResult<T> Unfound(ReadOutcome kind)
    {
        if (kind == ReadOutcome.Unreadable)
        {
            Count(RouterTelemetry.KeyMoveUnreadableSource);
        }

        if (kind == ReadOutcome.Absent)
        {
            return PromotionResult<T>.Of(PromotionKind.SourceAbsent);
        }

        return PromotionResult<T>.Of(kind == ReadOutcome.Unreadable ? PromotionKind.Unreadable : PromotionKind.Unavailable, kind);
    }

    private async ValueTask<PromotionResult<T>> UnreadableSourceAsync(PromotionRun run, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        if (!run.Quiet)
        {
            Count(RouterTelemetry.KeyMoveUnreadableSource);
        }

        var unreadable = PromotionResult<T>.Of(PromotionKind.Unreadable, ReadOutcome.Unreadable);

        // Forward read-through follows the inventory's length rule even when decoding fails.
        return snap.StoredBytes > _options.MaxValueBytes && CanDropFromSource(run, DecodeClass.TooLarge, false)
            ? await DroppedAsync(run, snap, unreadable, cancellationToken).ConfigureAwait(false)
            : unreadable;
    }

    private bool CanDropFromSource(PromotionRun run, DecodeClass classification, bool targetCachesNulls) =>
        !_reverse && run.Mover is null && KeyMoveValueClasses.Droppable(classification, _p.NoOrigin, targetCachesNulls);

    private async ValueTask<PromotionResult<T>> DroppedAsync(PromotionRun run, KeyMoveSnap snap, PromotionResult<T> ended, CancellationToken cancellationToken)
    {
        if (run.Quiet)
        {
            return ended;
        }

        var (stopped, unconfirmed) = await DropSourceAsync(run, snap, cancellationToken).ConfigureAwait(false);
        return (stopped ?? ended) with { UnconfirmedDelete = unconfirmed };
    }

    private PromotionResult<T>? Unmoved(PromotionRun run, MovedLife life, DecodeClass decoded, PathRead<T> served)
    {
        if (decoded == DecodeClass.TooLarge)
        {
            return PromotionResult<T>.Of(PromotionKind.TooLarge, served);
        }

        if (!_source.Maps(run.Key))
        {
            return PromotionResult<T>.Of(PromotionKind.Unmappable, served);
        }

        // A key whose moved life is below the minimum is left to its next read; none is never short.
        if (run.Mover is { } mover && IsShort(life.TtlMs, mover))
        {
            return PromotionResult<T>.Of(PromotionKind.ShortTtl, served);
        }

        return null;
    }

    // Why the run abandons before publishing, serving the decoded value uncached; null to publish.
    private string? AbandonReason(KeyMoveData data, long events, long started, long replied, long ttlMs)
    {
        if (_p.Clock.GetElapsedTime(started, replied) > _options.CaptureToSnapshotMax)
        {
            Count(RouterTelemetry.KeyMoveCaptureSlow);
            return "capture_slow";
        }

        if (_p.Clock.GetElapsedTime(started) > _options.PromotionTimeout || data.ConnectionEvents() != events)
        {
            Count(RouterTelemetry.KeyMovePromotionAbandoned);
            return "abandoned";
        }

        // A life that is a count below 1 ms is not published; none is published as none.
        return ttlMs is >= 0 and < 1 ? "abandoned" : null;
    }

    private Publication PublicationOf(Capture capture, long ttlMs)
    {
        var px = ttlMs < 0 ? MoveScripts.NoExpiry : ttlMs;
        return new Publication(capture.Token ?? throw new InvalidOperationException("A captured fence requires a token."), capture.Gate ?? throw new InvalidOperationException("A captured fence requires a gate."), _p.CacheId, MoveScripts.NewNonce(), FenceTtlMs, px, px == MoveScripts.NoExpiry ? MoveScripts.NoExpiry : capture.Tcap, !_reverse);
    }

    private async ValueTask<(bool Drained, PromotionResult<T>? Stopped, int Bytes)> PublishAsync(PromotionRun run, Capture capture, byte[] encoded, long ttlMs, PathRead<T> uncached, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        await At(SchedulePointStep.Publish).ConfigureAwait(false);
        if (!await run.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
        {
            return (false, PromotionResult<T>.Of(PromotionKind.OwnershipLost), 0);
        }

        var payload = (encoded, ttlMs);
        long published;
        int bytes;
        try
        {
            var (pending, encodedBytes, remaining) = snap.SourceValue is SourceMoveValue<T> moved && SourceMoveValue<T>.Windowed(moved.Validity)
                ? SubmitWindowedPublication(run, capture, payload, snap)
                : SubmitPublication(run, capture, payload, snap, precise: false);
            if (pending is null)
            {
                if (remaining == 0)
                {
                    return (false, PromotionResult<T>.Of(PromotionKind.Expiring, ExpiringRead(snap, uncached)), 0);
                }

                return (false, await OversizedPublicationAsync(run, capture, snap, uncached, cancellationToken).ConfigureAwait(false), 0);
            }

            bytes = encodedBytes;
            published = await pending.ConfigureAwait(false);
        }
        catch (OwnershipLostException)
        {
            return (false, PromotionResult<T>.Of(PromotionKind.OwnershipLost), 0);
        }

        // The mover pays for the bytes actually sent before its next key.
        run.Ownership.Published(bytes);
        var read = published == MoveScripts.PastDeadline ? ExpiringRead(snap, uncached) : uncached;
        var (drained, stopped) = await PublishOutcomeAsync(run, published, read, cancellationToken).ConfigureAwait(false);
        return (drained, stopped, bytes);
    }

    private (Task<long>? Pending, int Bytes, long TtlMs) SubmitWindowedPublication(PromotionRun run, Capture capture, (byte[] Encoded, long TtlMs) payload, KeyMoveSnap snap) =>
        _target.WithPreciseFrameWrite(precise =>
            SubmitPublication(run, capture, payload, snap, precise && run.Data.Scripts.UsesScripts));

    private (Task<long>? Pending, int Bytes, long TtlMs) SubmitPublication(PromotionRun run, Capture capture, (byte[] Encoded, long TtlMs) payload, KeyMoveSnap snap, bool precise)
    {
        var (encoded, ttlMs) = PublicationBytes(snap, payload.Encoded, payload.TtlMs, precise);
        if (ttlMs == 0 || (_p.SourceLayout is not null && encoded.Length > _options.MaxValueBytes))
        {
            return (null, encoded.Length, ttlMs);
        }

        var publication = PublicationOf(capture, ttlMs);
        var pending = run.Data.Scripts.PublishAsync(run.Keys, run.Unit.Id, encoded, publication, StillHeld(run.Ownership), _reverseTarget?.Layout, allowWatchedFallback: !precise);
        return (pending, encoded.Length, ttlMs);
    }

    private PathRead<T> ExpiringRead(KeyMoveSnap snap, PathRead<T> read)
    {
        if (_p.SourceLayout is null)
        {
            return read;
        }

        var now = _p.Clock.GetUtcNow();
        var stale = snap.SourceValue is SourceMoveValue<T> moved
            ? WithMoveToken(InterpretValidity(moved.Value, moved.Validity, now), MoveSide.InPlace, snap.Bytes).Stale
            : read.Stale;
        return PathRead<T>.Of(ReadOutcome.Absent) with { Stale = stale is { } candidate && now < candidate.PhysicalUntil ? candidate : null };
    }

    private async ValueTask<PromotionResult<T>> OversizedPublicationAsync(PromotionRun run, Capture capture, KeyMoveSnap snap, PathRead<T> read, CancellationToken token)
    {
        var oversized = PromotionResult<T>.Of(PromotionKind.TooLarge, read);
        if (_reverse && run.Mover is not null)
        {
            if (HidesTarget(snap) && await DeleteOlderTargetAsync(run, capture, snap, read, token).ConfigureAwait(false) is { } stopped)
            {
                return stopped;
            }

            // N itself is within the limit and only its in-place form is not, so the inventory would wait for it for ever. The origin loads it again.
            return _p.NoOrigin ? oversized : await DroppedAsync(run, snap, oversized, token).ConfigureAwait(false);
        }

        return CanDropFromSource(run, DecodeClass.TooLarge, false)
            ? await DroppedAsync(run, snap, oversized, token).ConfigureAwait(false)
            : oversized;
    }

    private (byte[] Encoded, long TtlMs) PublicationBytes(KeyMoveSnap snap, byte[] inner, long ttlMs, bool precise)
    {
        if (snap.SourceValue is not SourceMoveValue<T> moved)
        {
            return (inner, ttlMs);
        }

        var validity = moved.Validity;
        if (SourceMoveValue<T>.Remaining(validity, _p.Clock.GetUtcNow()) == 0)
        {
            return (inner, 0);
        }

        if (!SourceMoveValue<T>.Windowed(validity))
        {
            return (inner, ttlMs);
        }

        var fresh = validity.FreshUntil!.Value;
        if (precise)
        {
            return (EntryFrame.WritePrecise(inner, fresh, validity.PhysicalUntil!.Value), ttlMs);
        }

        // The destination may still have readers that do not support this frame. Publish only its fresh life.
        var left = fresh - snap.At;
        return fresh <= _p.Clock.GetUtcNow() ? (inner, 0) : (inner, Math.Max(0, (long)Math.Floor(left.TotalMilliseconds)));
    }

    // N cannot move, and its caller replaces it. An older L that N hides goes first, or a reader would meet it; an L that reads go on to is the value of the key and stays.
    private async ValueTask<PromotionResult<T>> ClearSourceAsync(PromotionRun run, Capture capture, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        var n = _source.Key(run.Key);
        KeyMoveKind? otherType = null;
        if (snap.Kind != ReadOutcome.Found)
        {
            otherType = await run.Data.Scripts.OtherSourceTypeAsync(n, RedisType.String).ConfigureAwait(false);
            if (otherType is null)
            {
                // No delete takes N, so L stays too.
                return PromotionResult<T>.Of(PromotionKind.Unreadable, ReadOutcome.Unreadable);
            }
        }

        var read = Interpret(snap, _source.Codec, authoritativeNull: true, movedSource: _p.SourceLayout is not null);
        if (read is not { FallsThrough: true, Stale: null } && await DeleteOlderTargetAsync(run, capture, snap, read, cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return stopped;
        }

        await At(SchedulePointStep.CompareDelete).ConfigureAwait(false);
        try
        {
            var deleted = otherType is { } type
                ? await run.Data.Scripts.SourceDeleteOtherTypeAsync(n, run.Data.Names.ControlFor(_p.Group, n), run.Unit.Id, type).ConfigureAwait(false)
                : await _source.CompareDeleteAsync(run.Key, run.Unit.Id, snap.Bytes ?? []).ConfigureAwait(false);
            return PromotionResult<T>.Of(PromotionKind.SourceAbsent) with { Cleared = deleted == 1 };
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            return PromotionResult<T>.Of(PromotionKind.Unavailable) with { Cleared = true, UnconfirmedDelete = true };
        }
    }

    // Nothing is published for a skip, so the bound on the capture does not apply to it.
    private ValueTask<PromotionResult<T>> SkipAsync(PromotionRun run, Capture capture, KeyMoveSnap snap, PromotionResult<T> skip, CancellationToken cancellationToken) => skip.Kind switch
    {
        PromotionKind.Unreadable or PromotionKind.Expired or PromotionKind.NullNotCached when run.Replaces => ClearSourceAsync(run, capture, snap, cancellationToken),
        PromotionKind.Unreadable or PromotionKind.NullNotCached or PromotionKind.TooLarge => LeaveSourceAsync(run, capture, snap, skip, cancellationToken),
        _ => ValueTask.FromResult(skip),
    };

    // Reads stop at N, so an L beside it is an older copy. When they go on to L, that one is the value of the key.
    private bool HidesTarget(KeyMoveSnap snap) => snap.Kind == ReadOutcome.Found && !IsPassedOver(snap);

    // The mover leaves N, which ends later by the release sweep or its own TTL. An older L that it hides goes first, or reads would return that one then.
    private async ValueTask<PromotionResult<T>> LeaveSourceAsync(PromotionRun run, Capture capture, KeyMoveSnap snap, PromotionResult<T> left, CancellationToken cancellationToken) =>
        _reverse && run.Mover is not null && HidesTarget(snap)
            ? await DeleteOlderTargetAsync(run, capture, snap, left.Read, cancellationToken).ConfigureAwait(false) ?? left
            : left;

    // Null when the older L is gone under the captured fence; a write that moved the fence keeps its L.
    // L also stays when N is gone, as another node may have moved N back to it. If the life of N can be over, N ended by itself, and a copy of it ends at the same moment, so L goes.
    private async ValueTask<PromotionResult<T>?> DeleteOlderTargetAsync(PromotionRun run, Capture capture, KeyMoveSnap snap, PathRead<T> uncached, CancellationToken cancellationToken)
    {
        var publication = PublicationOf(capture, MoveScripts.NoExpiry);
        await At(SchedulePointStep.Publish).ConfigureAwait(false);
        if (!await run.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
        {
            return PromotionResult<T>.Of(PromotionKind.OwnershipLost);
        }

        var n = _source.Key(run.Key);
        RedisKey? required = SharesServer(run) ? (RedisKey?)n : null;
        var present = required is null ? await ExistsAsync(n, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false) : true;
        if (present is null)
        {
            return PromotionResult<T>.Of(PromotionKind.Unavailable);
        }

        long deleted;
        try
        {
            deleted = present.Value ? await DeleteAsync(required).ConfigureAwait(false) : MoveScripts.SourceGone;
            if (deleted == MoveScripts.SourceGone && CanHaveEnded(_p.Clock, snap.Sent, snap.TtlMs))
            {
                deleted = await DeleteAsync(null).ConfigureAwait(false);
            }
        }
        catch (OwnershipLostException)
        {
            return PromotionResult<T>.Of(PromotionKind.OwnershipLost);
        }

        return deleted == MoveScripts.SourceGone
            ? PromotionResult<T>.Of(PromotionKind.SourceAbsent)
            : (await PublishOutcomeAsync(run, deleted, uncached, cancellationToken).ConfigureAwait(false)).Stopped;

        Task<long> DeleteAsync(RedisKey? source) => run.Data.Scripts.DeleteCapturedAsync(run.Keys, run.Unit.Id, publication, StillHeld(run.Ownership), source);
    }

    private async ValueTask<(bool Drained, PromotionResult<T>? Stopped)> PublishOutcomeAsync(PromotionRun run, long published, PathRead<T> uncached, CancellationToken cancellationToken)
    {
        switch (published)
        {
            case MoveScripts.Published:
                return (false, null);
            case MoveScripts.DestinationExists when run.Mover is null:
                var found = await ReadStandardAsync(run.Target, cancellationToken).ConfigureAwait(false);
                return (false, PromotionResult<T>.Of(PromotionKind.PublishFoundStandard, found.Kind == ReadOutcome.Found || found.Stops || found.Stale is not null ? found : uncached));
            case MoveScripts.DestinationExists:
                // The duplicate runs its compare-delete anyway, so L drains.
                return (true, null);
            case MoveScripts.FenceMoved when run.Attempt < _options.MaxFenceRetries:
                // A mutation happened: start again.
                return (false, PromotionResult<T>.Of(PromotionKind.Restart));
            case MoveScripts.FenceMoved:
                Count(RouterTelemetry.KeyMoveFenceRefused);
                return (false, PromotionResult<T>.Of(PromotionKind.FenceRefused, uncached));
            case MoveScripts.IdentityMismatch:
                return (false, new PromotionResult<T>(PromotionKind.IdentityAtPublish, uncached, run.Unit.Readmit()));
            case MoveScripts.PastDeadline:
                Count(RouterTelemetry.KeyMovePromotionExpiring);
                return (false, PromotionResult<T>.Of(PromotionKind.Expiring, uncached));
            default:
                return (false, PromotionResult<T>.Of(PromotionKind.Refused, uncached));
        }
    }

    // One script can check one of the two keys and delete the other.
    private bool SharesServer(PromotionRun run) => !run.Data.Names.Cluster && ReferenceEquals(_p.Plane.Data, run.Data);

    // The source stays as the copy unless the target is there.
    private async ValueTask<(PromotionResult<T>? Stopped, bool Unconfirmed)> DeleteSourceAsync(PromotionRun run, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        // The ordinary forward mover and every move back keep both keys in this database. Confirm the target at the instant of deletion: on the way back the mover of another node may delete it.
        if ((_reverse || (run.Mover is not null && _p.Source is null && _p.SourceLayout is null)) && SharesServer(run))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!run.Data.IsConnected())
            {
                return default;
            }

            await At(SchedulePointStep.ConfirmDestination).ConfigureAwait(false);
            return await DropSourceAsync(run, snap, cancellationToken, requiredTarget: run.Target).ConfigureAwait(false);
        }

        if (await ExistsAsync(run.Target, SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false) != true)
        {
            return UndeletedSource();
        }

        return await DropSourceAsync(run, snap, cancellationToken).ConfigureAwait(false);
    }

    // On the way back N may still hold the value when its copy is gone, so the key does not count as moved.
    private (PromotionResult<T>? Stopped, bool Unconfirmed) UndeletedSource() =>
        (_reverse ? PromotionResult<T>.Of(PromotionKind.Refused) : null, false);

    // Compare against the exact bytes read and keep admission while an unconfirmed delete can still land.
    private async ValueTask<(PromotionResult<T>? Stopped, bool Unconfirmed)> DropSourceAsync(PromotionRun run, KeyMoveSnap snap, CancellationToken cancellationToken, RedisKey? requiredTarget = null)
    {
        await At(SchedulePointStep.CompareDelete).ConfigureAwait(false);
        if (!await run.Ownership.HoldsAsync(cancellationToken).ConfigureAwait(false))
        {
            return (PromotionResult<T>.Of(PromotionKind.OwnershipLost), false);
        }

        try
        {
            var owned = StillHeld(run.Ownership);
            if (requiredTarget is { } target)
            {
                var key = _source.Key(run.Key);
                var deleted = await run.Data.Scripts.CompareDeleteStringAsync(key, run.Data.Names.ControlFor(_p.Group, key), run.Unit.Id, snap.Bytes ?? [], owned, target).ConfigureAwait(false);
                if (deleted == MoveScripts.TargetGone)
                {
                    return UndeletedSource();
                }
            }
            else
            {
                _ = await _source.CompareDeleteAsync(run.Key, run.Unit.Id, snap.Bytes ?? [], owned).ConfigureAwait(false);
            }
        }
        catch (OwnershipLostException)
        {
            return (PromotionResult<T>.Of(PromotionKind.OwnershipLost), false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            return (null, true);
        }

        return default;
    }

    // A duplicate is copied once the purge of a start that tolerates it has run, so it counts as one only when decoding accepts it, and its encoded size is kept for the memory estimate.
    private async ValueTask<DryRunProbe> DuplicateOfAsync(string key, MoverFlavor mover, KeyMoveSnap snap, DryRunProbe probe, bool decoded, CancellationToken cancellationToken)
    {
        var checkedProbe = decoded ? probe : await ProbeDecodedAsync(key, mover, snap, cancellationToken).ConfigureAwait(false);
        return checkedProbe.Class == DryRunClasses.Movable ? checkedProbe with { Class = DryRunClasses.Duplicate } : checkedProbe;
    }

    private async ValueTask<DryRunProbe> ProbeDecodedAsync(string key, MoverFlavor mover, KeyMoveSnap snap, CancellationToken cancellationToken)
    {
        // Only the mover and the key of the run are read on this path: it never fences, publishes or deletes.
        var run = new PromotionRun(key, _p.StandardKey(key), default, mover, null!, null!, 0, AlwaysOwned.Instance, Quiet: true);
        var bytes = snap.StoredBytes;
        var (served, skipped, life) = await ReadSourceAsync(run, snap, cancellationToken).ConfigureAwait(false);
        if (skipped is { } stop)
        {
            return new DryRunProbe(SkippedClass(stop.Kind), bytes, null, Decoded: true);
        }

        try
        {
            var encoded = Encode(snap, served, out var lease);
            using var format = lease;
            var (payload, ttl) = PublicationBytes(snap, encoded, life.TtlMs, _target.WritesPreciseFrames);
            var result = ttl switch
            {
                0 => DryRunClasses.Expired,
                _ when _p.SourceLayout is not null && payload.Length > _options.MaxValueBytes => DryRunClasses.TooLarge,
                _ => DryRunClasses.Movable,
            };
            return new DryRunProbe(result, bytes, result == DryRunClasses.Movable ? payload.Length : null, Decoded: true);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return new DryRunProbe(DryRunClasses.Unreadable, bytes, null, Decoded: true);
        }
    }

    private async ValueTask<PathRead<T>> ReadStandardAsync(string n, CancellationToken cancellationToken) =>
        Interpret(await SnapAsync(n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true, movedSource: _p.SourceLayout is not null);

    private async ValueTask<KeyMoveSnap> SourceSnapAsync(string key, CancellationToken cancellationToken, Action<long, long>? observeSourceTtl = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_source.IsAvailable)
        {
            return KeyMoveSnap.Of(ReadOutcome.Unavailable);
        }

        await At(SchedulePointStep.ReadSource).ConfigureAwait(false);
        var requestedAt = observeSourceTtl is null ? 0 : _p.Clock.GetUtcNow().ToUnixTimeMilliseconds();
        var snap = await _source.SnapshotAsync(key, cancellationToken).ConfigureAwait(false);
        if (snap is { Kind: ReadOutcome.Found, TtlMs: >= 0 })
        {
            observeSourceTtl?.Invoke(snap.TtlMs, requestedAt);
        }

        return snap;
    }

    // The supersession markers belong to the forward NoOrigin writes.
    private string? MarkerField(KeyMoveData data, string key) => _p.NoOrigin && !_reverse ? data.Names.MarkerField(_p.InPlaceKey(key)) : null;

    private ValueTask At(SchedulePointStep step) => _p.Schedule.AtAsync(step);

    private void Count(string counter) => RouterTelemetry.CountMove(counter, _p.CacheId, _p.Group);

    private readonly record struct PromotionRun(string Key, string Target, FencedKeys Keys, MoverFlavor? Mover, AdmittedUnit Unit, KeyMoveData Data, int Attempt, IMoveOwnership Ownership, bool Quiet = false)
    {
        /// <summary>The caller replaces the whole value, so it needs no source that cannot be read.</summary>
        public bool Replaces { get; init; }
    }
}
