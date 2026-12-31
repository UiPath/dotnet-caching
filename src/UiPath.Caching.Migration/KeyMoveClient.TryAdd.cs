using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    ValueTask<TryAddResult<T>> IPathClient<T>.TryAddAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (value is not null)
        {
            var lifetime = deadline is { } at ? at - _p.Clock.GetUtcNow() : (TimeSpan?)null;
            return TryAddCoreAsync(key, value, lifetime, deadline, cancellationToken);
        }

        return Moving
            ? ValueTask.FromResult(TryAddResult<T>.Failed(WriteOutcome.NotSent))
            : _plain.TryAddAsync(key, null, deadline, cancellationToken);
    }

    /// <summary>The library's swap. It has no checked form while the keys move, so nothing is sent and the swap reports that it failed.</summary>
    public ValueTask<SwapResult<T>> SetIfChangedAsync(string key, T? value, IEqualityComparer<T> comparer, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return _plain.SetIfChangedAsync(key, value, comparer, deadline, cancellationToken);
        }

        RouterTelemetry.CountMove(RouterTelemetry.KeyMoveMemberRefused, _p.CacheId, _p.Group, RouterTelemetry.RefusedSetIfChanged);
        return ValueTask.FromResult(new SwapResult<T>(default, WriteOutcome.NotSent));
    }

    /// <summary>A refresh runs where the key lives: through the library when no key move applies. It has no checked form while the keys move, so nothing is sent.</summary>
    public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return _plain.RefreshAsync(key, expiry, cancellationToken);
        }

        RouterTelemetry.CountMove(RouterTelemetry.KeyMoveMemberRefused, _p.CacheId, _p.Group, RouterTelemetry.RefusedRefresh);
        return ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent);
    }

    /// <summary>The library's fill; while the keys move, the admitted fill of a managed state, and none where writes are plain.</summary>
    public async ValueTask<FillResult<T>> TryFillAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return await _plain.TryFillAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        }

        if (value is null)
        {
            return default;
        }

        // Plain writes land on the in-place key while the reads prefer the standard one, and the move can advance between the read and the write: no admitted form exists, so the fill is refused.
        if (PlanFor(write: true).Mode == KeyMoveMode.Plain)
        {
            return default;
        }

        var box = new FillBox<T>();
        var written = await FillAsync(key, value, deadline, box, cancellationToken).ConfigureAwait(false);
        return written.Outcome switch
        {
            WriteOutcome.Committed => new FillResult<T>(FillOutcome.Added, null, deadline),
            _ when box.Lost && (box.Stored is not null || box.CachedNull) => new FillResult<T>(FillOutcome.Existed, box.Stored, box.StoredExpiration),
            _ when box.Lost && box.Unreadable => new FillResult<T>(FillOutcome.Unreadable, null),
            _ => default,
        };
    }

    public async ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return await _plain.ContainsAsync(key, cancellationToken).ConfigureAwait(false);
        }

        if (_p.SourceLayout is null)
        {
            return null;
        }

        var read = await ReadAsync(key, cancellationToken).ConfigureAwait(false);
        return read.Kind == ReadOutcome.Found || read.Stops;
    }

    /// <summary>The remaining life: the library's own read when no key move applies, otherwise a PTTL on the side the reads use.</summary>
    public async ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken cancellationToken)
    {
        if (!Moving)
        {
            return await _plain.TimeToLiveAsync(key, cancellationToken).ConfigureAwait(false);
        }

        var expiration = await ExpireTimeAsync(key, cancellationToken).ConfigureAwait(false);
        return expiration is { } at ? at - _p.Clock.GetUtcNow() : null;
    }

    public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) => _p.SourceLayout is null
        ? ReadExpirationAsync(key, PlanFor(write: false), cancellationToken)
        : ReadAdmittedSourceAsync(key, static (self, callerKey, plan, token) => self.ReadExpirationAsync(callerKey, plan, token), unavailable: null, cancellationToken);

    /// <summary>Creates an absent key using the write form for the current state, after checking both sides.</summary>
    public ValueTask<TryAddResult<T>> TryAddAsync(string key, T value, TimeSpan? lifetime, CancellationToken cancellationToken)
    {
        var deadline = _p.SourceLayout is not null && lifetime is { } life ? _p.Clock.GetUtcNow() + life : (DateTimeOffset?)null;
        return TryAddCoreAsync(key, value, lifetime, deadline, cancellationToken);
    }

    async ValueTask<AddResult> IPathClient<T>.TryCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (PlanFor(write: true).Mode == KeyMoveMode.Plain)
        {
            return await _plain.TryCreateAsync(key, value, deadline, cancellationToken).ConfigureAwait(false);
        }

        TimeSpan? lifetime = deadline - _p.Clock.GetUtcNow();
        if (lifetime <= TimeSpan.Zero)
        {
            return AddOutcome.NotSent;
        }

        var result = await TryAddCoreAsync(key, value, lifetime, deadline, cancellationToken).ConfigureAwait(false);
        return ResultOf(result);
    }

    // The two slots are checked by two scripts, so a peer can write the in-place row between them. Anything but an absent row undoes the create, only while its fence holds this create's nonce and it holds this value, and the add reports why.
    internal async ValueTask<long> ConfirmCrossSlotCreateAsync(KeyMoveData data, FencedKeys source, FencedKeys standard, string identity, MoveScripts.ReverseCreate create)
    {
        long status;
        try
        {
            status = await data.Scripts.CheckReverseSourceAbsentAsync(source, identity, _p.CacheId).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            await UndoCrossSlotCreateAsync(data, standard, create).ConfigureAwait(false);
            throw;
        }

        if (status == MoveScripts.Published)
        {
            return status;
        }

        if (status == MoveScripts.DestinationExists)
        {
            Count(ReverseCreateCrossSlot);
        }

        await UndoCrossSlotCreateAsync(data, standard, create).ConfigureAwait(false);
        return status;
    }

    private static long? CreateMilliseconds(TimeSpan? lifetime)
    {
        var px = lifetime is { } span ? (long)Math.Ceiling(span.TotalMilliseconds) : MoveScripts.NoExpiry;
        return px is < 1 and not MoveScripts.NoExpiry ? null : px;
    }

    private static bool EncodesInPlaceCreate(KeyMoveMode mode) =>
        mode is KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.ReverseS4;

    private static bool HasCreateSchedulePoint(KeyMoveMode mode) =>
        mode is KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.Copied or KeyMoveMode.Done or KeyMoveMode.ReverseS1 or KeyMoveMode.ReverseS4;

    private static AddResult ResultOf(TryAddResult<T> result) => result switch
    {
        { Kind: TryAddKind.Created } => AddOutcome.Added,
        { Kind: TryAddKind.Exists } => AddOutcome.Exists,
        { Failure: { Outcome: WriteOutcome.Unknown, SettleWithin: { } window } } => AddResult.UnknownWithin(window),
        { Failure.Outcome: WriteOutcome.Unknown } => AddOutcome.Unknown,
        _ => AddOutcome.NotSent,
    };

    private static TryAddResult<T> CreateOutcome(long code, AdmittedUnit unit) => code switch
    {
        MoveScripts.IdentityMismatch => unit.Readmit() ? TryAddResult<T>.Rerun : TryAddResult<T>.Refused(unit.Ep, unit.Id),
        MoveScripts.Published => TryAddResult<T>.Created,
        MoveScripts.DestinationExists => TryAddResult<T>.Exists(null),
        MoveScripts.LiveSupersession => TryAddResult<T>.Helped,
        _ => TryAddResult<T>.Failed(WriteOutcome.NotSent),
    };

    private static bool[] ExpirySides(KeyMoveMode mode) => mode switch
    {
        KeyMoveMode.Done => [false],
        KeyMoveMode.Preparing or KeyMoveMode.Switching => [true],
        _ => [false, true, false],
    };

    // An undo that fails leaves the created value live, so the add reports Unknown.
    private async ValueTask UndoCrossSlotCreateAsync(KeyMoveData data, FencedKeys standard, MoveScripts.ReverseCreate create)
    {
        try
        {
            _ = await data.Scripts.DeleteStandardIfFencedAsync(standard, create.Nonce, create.Value).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            Count(ReverseCreateUndoFailed);
            throw;
        }
    }

    private async ValueTask<DateTimeOffset?> ReadExpirationAsync(string key, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        if (plan.Mode == KeyMoveMode.Plain && (_p.SourceLayout is not null || !Moving))
        {
            return await _p.Plain.ExpireTimeAsync(key, cancellationToken).ConfigureAwait(false);
        }

        // The read plan checks N in done, L in preparing and switching, otherwise N, L, then N again. Read only life, without decoding or promotion.
        var data = Data;
        if (data is null || !data.IsConnected())
        {
            throw new CacheUnavailableException($"Cache '{_p.CacheId}' could not answer a read of the expiry.");
        }

        try
        {
            foreach (var onSource in ExpirySides(plan.Mode))
            {
                var (found, expiration) = onSource
                    ? await ExpiryOnSourceAsync(key, cancellationToken).ConfigureAwait(false)
                    : await ExpiryOnStandardAsync(data, key).ConfigureAwait(false);
                if (found)
                {
                    return expiration;
                }
            }

            return null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            throw new CacheUnavailableException($"Cache '{_p.CacheId}' could not answer a read of the expiry.", ex);
        }
    }

    private async ValueTask<(bool Found, DateTimeOffset? Expiration)> ExpiryOnSourceAsync(string key, CancellationToken cancellationToken)
    {
        var snap = await Source.SnapshotAsync(key, cancellationToken).ConfigureAwait(false);
        if (snap.Kind != ReadOutcome.Found)
        {
            return (false, null);
        }

        return (true, snap.TtlMs < 0 ? null : ExpirationAfter(snap.TtlMs));
    }

    private async ValueTask<(bool Found, DateTimeOffset? Expiration)> ExpiryOnStandardAsync(KeyMoveData data, string key)
    {
        var life = await data.Db.KeyTimeToLiveAsync(Key(Standard(key)), Master).ConfigureAwait(false);
        if (life is { } span)
        {
            return (true, ExpirationAfter((long)Math.Ceiling(span.TotalMilliseconds)));
        }

        return (await data.Db.KeyExistsAsync(Key(Standard(key)), Master).ConfigureAwait(false), null);
    }

    private async ValueTask<TryAddResult<T>> TryAddCoreAsync(string key, T value, TimeSpan? lifetime, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (CreateMilliseconds(lifetime) is not { } px)
        {
            return TryAddResult<T>.Failed(WriteOutcome.NotSent);
        }

        var plan = PlanFor(write: true);
        var run = 0;
        while (true)
        {
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await PlainTryAddAsync(key, value, px, deadline, cancellationToken).ConfigureAwait(false);
            }

            // Union and done modes refuse creates. switching and returning also refuse creates for NoOrigin caches.
            if (CreateIsClosed(plan.Mode))
            {
                throw Unavailable();
            }

            // A live marker is helped away and the create runs again from the union check, a few times, then it is unavailable.
            var result = await TryAddHelpingAsync(key, value, px, deadline, plan, cancellationToken).ConfigureAwait(false);
            if (result.Kind != TryAddKind.Rerun)
            {
                return result;
            }

            // The identity changed under the call: it is built again under the new one.
            if (await TryAddRerunPlanAsync(result.RefusedBy, key, run, cancellationToken).ConfigureAwait(false) is not { } next)
            {
                return TryAddResult<T>.Failed(WriteOutcome.NotSent);
            }

            plan = next;
            run += 2;
        }
    }

    private ValueTask<TryAddResult<T>> PlainTryAddAsync(string key, T value, long px, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
        _p.SourceLayout is null
            ? PlainCreateAsync(key, value, px, deadline, cancellationToken)
            : PlainSourceCreateAsync(key, value, deadline, cancellationToken);

    private async ValueTask<KeyMovePlan?> TryAddRerunPlanAsync((long Ep, string Id)? refusedBy, string key, int run, CancellationToken cancellationToken)
    {
        Count(IdentityRerun);
        if (refusedBy is not { } refused)
        {
            await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
            return run >= _options.MaxReruns ? null : PlanFor(write: true);
        }

        return run >= _options.MaxReruns ? null : await CaughtUpPlanAsync(refused, key, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<TryAddResult<T>> TryAddHelpingAsync(string key, T value, long px, DateTimeOffset? deadline, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var helps = 0;
        var result = await TryAddOnceAsync(key, value, px, deadline, plan, cancellationToken).ConfigureAwait(false);
        while (result.Kind == TryAddKind.Helped)
        {
            if (++helps > _options.MaxMarkerHelps)
            {
                RouterTelemetry.CountMarker(RouterTelemetry.KeyMovePendingWrite, _p.CacheId, _p.Group);
                throw Unavailable();
            }

            result = await TryAddOnceAsync(key, value, px, deadline, plan, cancellationToken).ConfigureAwait(false);
        }

        return result;
    }

    private DateTimeOffset? ExpirationAfter(long milliseconds) =>
        milliseconds < 0 ? null : _p.Clock.GetUtcNow().AddMilliseconds(milliseconds);

    // Ask for expiry without decoding or promoting a value.
    // True for L, read through the source side; false for N.
    private async ValueTask<TryAddResult<T>> PlainSourceCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken token)
    {
        var result = await _plain.TryCreateAsync(key, value, deadline, token).ConfigureAwait(false);
        return result.Outcome switch
        {
            AddOutcome.Added => TryAddResult<T>.Created,
            AddOutcome.Exists => TryAddResult<T>.Exists(null),
            AddOutcome.NotSent => TryAddResult<T>.Failed(WriteOutcome.NotSent),
            _ => TryAddResult<T>.Failed(new WriteResult(WriteOutcome.Unknown, result.SettleWithin)),
        };
    }

    private async ValueTask<TryAddResult<T>> PlainCreateAsync(string key, T value, long px, DateTimeOffset? deadline, CancellationToken cancellationToken)
    {
        if (!Source.IsAvailable)
        {
            return TryAddResult<T>.Failed(WriteOutcome.NotSent);
        }

        try
        {
            px = MoveLifetime(px, deadline);
            if (px == 0)
            {
                return TryAddResult<T>.Failed(WriteOutcome.NotSent);
            }

            var bytes = EncodeForMove(Source.Codec, value, deadline, out var lease);
            using var format = lease;
            var created = await Source.CreateAsync(key, bytes, px).ConfigureAwait(false);
            return created ? TryAddResult<T>.Created : TryAddResult<T>.Exists(null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return TryAddResult<T>.Failed(Typed(WriteOutcome.Unknown));
        }
    }

    private async ValueTask<TryAddResult<T>> TryAddOnceAsync(string key, T value, long px, DateTimeOffset? deadline, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        // The union check first: a value in either side is the answer, and a value found in Src is promoted by the read.
        var existing = await ReadForCreateAsync(key, cancellationToken).ConfigureAwait(false);
        if (existing.Kind != ReadOutcome.Absent && !(existing.Kind == ReadOutcome.Unreadable && ChecksReverseSource(plan.Mode)))
        {
            return existing.Kind == ReadOutcome.Found ? TryAddResult<T>.Exists(existing.Value) : TryAddResult<T>.Failed(WriteOutcome.NotSent);
        }

        // The create of copied-back checks L alone, so a cached null on N, where reads stop, is found here.
        if (existing.Stops && plan.Mode == KeyMoveMode.ReverseS4)
        {
            return TryAddResult<T>.Exists(null);
        }

        var (admitted, replan) = await AdmitAsync(promotion: false, plan.Act?.Id, cancellationToken).ConfigureAwait(false);
        if (replan)
        {
            return TryAddResult<T>.Rerun;
        }

        using var unit = admitted ?? throw Unavailable();
        unit.RecordId = plan.RecordId;
        if (Data is not { } data || !data.IsConnected() || SourceUnavailable(plan.Mode is not (KeyMoveMode.Copied or KeyMoveMode.Done)))
        {
            return TryAddResult<T>.Failed(WriteOutcome.NotSent);
        }

        var shared = await AcquireMoveWriteAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            long code;
            await using (shared)
            {
                code = await SendCreateAsync(data, key, value, px, deadline, plan.Mode, unit, existing.Stale, cancellationToken).ConfigureAwait(false);
                shared?.Settled();
            }

            return code == MoveScripts.DestinationExists && _p.SourceLayout is not null
                ? await ConfirmCreateConflictAsync(key, cancellationToken).ConfigureAwait(false)
                : CreateOutcome(code, unit);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return TryAddResult<T>.Failed(Typed(WriteOutcome.Unknown));
        }
    }

    private async ValueTask<long> SendCreateAsync(KeyMoveData data, string key, T value, long px, DateTimeOffset? deadline, KeyMoveMode mode, AdmittedUnit unit, SourceStaleCandidate<T>? stale, CancellationToken token)
    {
        if (ChecksReverseSource(mode))
        {
            return await CreateReverseStandardAsync(data, key, value, new ReverseCreateRequest(Standard(key), px, deadline, unit.Id, stale), token).ConfigureAwait(false);
        }

        if (HasCreateSchedulePoint(mode))
        {
            await At(FillPoint(mode)).ConfigureAwait(false);
        }

        token.ThrowIfCancellationRequested();
        px = MoveLifetime(px, deadline);
        if (px == 0)
        {
            return MoveScripts.PastDeadline;
        }

        var n = Standard(key);
        if (_p.SourceLayout is not null && stale is not null)
        {
            var inPlace = EncodesInPlaceCreate(mode) || mode == KeyMoveMode.ReverseS3 || RefreshesInPlace(mode, stale);
            var bytes = EncodeForMove(inPlace ? Source.Codec : _p.Standard, value, deadline, out var checkedLease);
            using var checkedFormat = checkedLease;
            return await CheckedFillAsync(data, key, n, bytes, px, inPlace, unit, stale).ConfigureAwait(false);
        }

        WriteLease lease = default;
        var inPlaceBytes = EncodesInPlaceCreate(mode) ? EncodeForMove(Source.Codec, value, deadline, out lease) : null;
        using var format = lease;
        return mode switch
        {
            KeyMoveMode.Preparing or KeyMoveMode.Switching => await Source.SetAsync(key, unit.Id, inPlaceBytes!, px, true).ConfigureAwait(false),
            KeyMoveMode.Done => CreatedCode(await data.Db.StringSetAsync(Key(n), _p.Standard.Encode(value), Expiry(px), When.NotExists, Master).ConfigureAwait(false)),
            KeyMoveMode.Copied => await data.Scripts.FillAsync(Fenced(data, n), unit.Id, _p.Standard.Encode(value), px, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false),
            KeyMoveMode.ReverseS1 => await CreateOnStandardAsync(data, n, key, value, px, unit).ConfigureAwait(false),
            KeyMoveMode.ReverseS4 => await data.Scripts.FillAsync(ReverseFenced(data, key), unit.Id, inPlaceBytes!, px, MoveScripts.NewNonce(), FenceTtlMs, Source.Layout).ConfigureAwait(false),
            KeyMoveMode.ReverseS3 => await CaptureAndPublishAsync(data, Source.Key(key), key, value, px, deadline, unit, token, reverse: true).ConfigureAwait(false),
            _ => await CaptureAndPublishAsync(data, n, key, value, px, deadline, unit, token).ConfigureAwait(false),
        };
    }

    private async ValueTask<TryAddResult<T>> ConfirmCreateConflictAsync(string key, CancellationToken token)
    {
        var held = await ReadForCreateAsync(key, token).ConfigureAwait(false);
        return held.Kind == ReadOutcome.Found ? TryAddResult<T>.Exists(held.Value) : TryAddResult<T>.Failed(WriteOutcome.NotSent);
    }

    private bool ChecksReverseSource(KeyMoveMode mode) => mode == KeyMoveMode.ReverseS1 && _p.SourceLayout is not null;

    private async ValueTask<long> CreateReverseStandardAsync(KeyMoveData data, string key, T value, ReverseCreateRequest request, CancellationToken token)
    {
        var inPlace = Source.Key(key);
        if (inPlace == request.Standard || !data.Scripts.UsesScripts || Source.Layout is not { } layout)
        {
            return MoveScripts.GateRefused;
        }

        var crossSlot = data.Names.Cluster && data.Names.SlotOf(inPlace) != data.Names.SlotOf(request.Standard);
        var source = ReverseFenced(data, key);
        var observed = crossSlot
            ? default(MoveScripts.ReverseCreateObservation)
            : await ObserveReverseCreateAsync(data, key, source.Fence, request, token).ConfigureAwait(false);
        if (observed is not { } observation)
        {
            return MoveScripts.DestinationExists;
        }

        await At(SchedulePointStep.Fill).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        var bytes = EncodeForMove(_p.Standard, value, request.Deadline, out var lease);
        using var format = lease;
        if (crossSlot && await RefuseCrossSlotRetirementAsync(data, source, request.Identity).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        var px = MoveLifetime(request.TtlMs, request.Deadline);
        if (px == 0)
        {
            return MoveScripts.PastDeadline;
        }

        token.ThrowIfCancellationRequested();
        var standard = Fenced(data, request.Standard);
        var create = new MoveScripts.ReverseCreate(bytes, px, MoveScripts.NewNonce(), FenceTtlMs, observation);
        if (!crossSlot)
        {
            return await data.Scripts.CreateReverseStandardAsync(source, standard, request.Identity, _p.CacheId, create, layout).ConfigureAwait(false);
        }

        var created = await data.Scripts.CreateStandardIfAbsentAsync(standard, request.Identity, _p.CacheId, create).ConfigureAwait(false);
        return created == MoveScripts.Published ? await ConfirmCrossSlotCreateAsync(data, source, standard, request.Identity, create).ConfigureAwait(false) : created;
    }

    private async ValueTask<MoveScripts.ReverseCreateObservation?> ObserveReverseCreateAsync(KeyMoveData data, string key, RedisKey fence, ReverseCreateRequest request, CancellationToken token)
    {
        if (request.Stale is { } stale)
        {
            return stale is { MoveToken: { } expected, MoveFence: { } captured } && stale.MoveIdentity == request.Identity
                ? new MoveScripts.ReverseCreateObservation(stale.MoveSide, expected, captured)
                : null;
        }

        // A nonservable row may still exist. Read the fence before taking its comparison token.
        if (await ReadFillFenceAsync(data, fence).ConfigureAwait(false) is not { } current)
        {
            return null;
        }

        var snapshot = await SourceSnapAsync(key, SchedulePointStep.ReadSource, token).ConfigureAwait(false);
        var read = Interpret(snapshot, Source.Codec);
        if (read.Kind is not (ReadOutcome.Absent or ReadOutcome.Unreadable))
        {
            return null;
        }

        if (snapshot.Bytes is { } bytes)
        {
            return new MoveScripts.ReverseCreateObservation(MoveSide.InPlace, bytes, current);
        }

        return read.Kind == ReadOutcome.Absent ? default(MoveScripts.ReverseCreateObservation) : null;
    }

    private async ValueTask<long?> RefuseCrossSlotRetirementAsync(KeyMoveData data, FencedKeys source, string identity)
    {
        var status = await data.Scripts.CheckReverseSourceAbsentAsync(source, identity, _p.CacheId).ConfigureAwait(false);
        if (status == MoveScripts.DestinationExists)
        {
            Count(ReverseCreateCrossSlot);
            return MoveScripts.DestinationExists;
        }

        // The standard slot can create only under the same identity, with no retirement to perform.
        return status == MoveScripts.Published ? null : status;
    }

    private ValueTask<PathRead<T>> ReadForCreateAsync(string key, CancellationToken cancellationToken)
    {
        if (_p.SourceLayout is not null)
        {
            return ReadAsync(key, cancellationToken);
        }

        var plan = PlanFor(write: false);
        return plan.Mode == KeyMoveMode.Plain ? _plain.ReadAsync(key, cancellationToken) : ReadManagedAsync(key, plan, cancellationToken);
    }

    // The older copy is helped away, and the create runs again from the union check.
    private async ValueTask<long> HelpSupersededAsync(string key, Capture capture, AdmittedUnit unit, CancellationToken cancellationToken) =>
        await _helper.OnSupersededAsync(new SupersededKey(_p.Group, _p.CacheId, key, capture.Marker, unit.Id), cancellationToken).ConfigureAwait(false) switch
        {
            SupersessionAction.Retry => MoveScripts.LiveSupersession,
            SupersessionAction.Rerun => MoveScripts.IdentityMismatch,
            _ => MoveScripts.GateRefused,
        };

    // In returning, fill N under G, then delete L under GL only if created. Claim after creation, so a refused trailing step neither reruns nor undoes it.
    private async ValueTask<long> CreateOnStandardAsync(KeyMoveData data, string n, string key, T value, long px, AdmittedUnit unit)
    {
        var created = await data.Scripts.FillAsync(Fenced(data, n), unit.Id, _p.Standard.Encode(value), px, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false);
        if (created != MoveScripts.Published)
        {
            return created;
        }

        try
        {
            await At(SchedulePointStep.Bump).ConfigureAwait(false);
            _ = await data.Scripts.BumpAsync(ReverseFenced(data, key), unit.Id, MoveScripts.NewNonce(), FenceTtlMs, BumpOperation.Delete).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            // The standard fill already committed the claim, so a trailing delete failure preserves that result.
            _ = ex;
        }

        return MoveScripts.Published;
    }

    // In copying, capture the target fence, check both masters for the key, then recheck the target after probing the source. Publish with NX and a relative TTL (tcap -1, no deadline, no -3).
    // Forward the target is N under G; reverse it is L under GL, and N is the source.
    private async ValueTask<long> CaptureAndPublishAsync(KeyMoveData data, string target, string key, T value, long px, DateTimeOffset? deadline, AdmittedUnit unit, CancellationToken cancellationToken, bool reverse = false)
    {
        var keys = reverse ? ReverseFenced(data, key) : Fenced(data, target);
        for (var attempt = 0; attempt <= _options.MaxFenceRetries; attempt++)
        {
            await At(SchedulePointStep.Capture).ConfigureAwait(false);
            var capture = await data.Scripts.CaptureAsync(keys, unit.Id, _p.CacheId, MoveScripts.NewNonce(), FenceTtlMs, reverse ? null : MarkerFieldOf(data, key)).ConfigureAwait(false);
            if (await CaptureRefusalAsync(capture, key, unit, cancellationToken).ConfigureAwait(false) is { } refused)
            {
                return refused;
            }

            // Something exists now: the claim is not ours. A value still in Src is promoted by the next read.
            if (capture.DestinationExists || await AnyExistsAsync(target, key, reverse, cancellationToken).ConfigureAwait(false))
            {
                return MoveScripts.DestinationExists;
            }

            await At(SchedulePointStep.Publish).ConfigureAwait(false);
            var remaining = MoveLifetime(px, deadline);
            if (remaining == 0)
            {
                return MoveScripts.PastDeadline;
            }

            var publication = PublicationFor(capture, remaining, MoveScripts.NoExpiry);
            var bytes = EncodeForMove(reverse ? Source.Codec : _p.Standard, value, deadline, out var lease);
            using var format = lease;
            var code = await data.Scripts.PublishAsync(keys, unit.Id, bytes, publication, layout: ReverseLayout(reverse)).ConfigureAwait(false);
            if (code != MoveScripts.FenceMoved)
            {
                return code;
            }

            // The fence moved: a mutation happened, so the capture and the union check run again.
        }

        return MoveScripts.FenceMoved;
    }

    // The code a refused capture ends the create with; null when the fence was captured. A closed cache gate makes the create unavailable.
    private async ValueTask<long?> CaptureRefusalAsync(Capture capture, string key, AdmittedUnit unit, CancellationToken cancellationToken)
    {
        if (capture.Code == MoveScripts.IdentityMismatch)
        {
            return MoveScripts.IdentityMismatch;
        }

        if (capture.Code == MoveScripts.LiveSupersession)
        {
            return await HelpSupersededAsync(key, capture, unit, cancellationToken).ConfigureAwait(false);
        }

        if (!capture.Captured)
        {
            Count(RouterTelemetry.KeyMoveGateClosed);
            throw Unavailable();
        }

        return null;
    }

    // The source on its master, then the target again; a probe that cannot be made counts as a key that exists.
    private async ValueTask<bool> AnyExistsAsync(string target, string key, bool reverse, CancellationToken cancellationToken)
    {
        var source = reverse
            ? await ExistsAsync(Standard(key), SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false)
            : await SourceExistsAsync(key, SchedulePointStep.ProbeSource, cancellationToken).ConfigureAwait(false);
        return source != false || await ExistsAsync(target, SchedulePointStep.ConfirmDestination, cancellationToken).ConfigureAwait(false) != false;
    }

    private readonly record struct ReverseCreateRequest(string Standard, long TtlMs, DateTimeOffset? Deadline, string Identity, SourceStaleCandidate<T>? Stale);
}
