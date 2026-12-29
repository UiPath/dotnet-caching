using System.Runtime.ExceptionServices;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Processes one scan unit under its lease and saves its cursor after each batch.</summary>
internal sealed class MoverUnitRunner
{
    private const long EndBatch = -2;
    private const long RetryOom = -1;
    private const CommandFlags Master = CommandFlags.DemandMaster;
    private const string Unmappable = "unmappable";

    // A pace that has lasted more than this many polls is shown as a pause, so a unit that waits for minutes is not silent.
    private const int PacingReportedAfterSlices = 3;

    // A shorter wait ends at once and only repeats the state checks; the rate carries it into the next reservation.
    private static readonly TimeSpan ShortestWait = TimeSpan.FromMilliseconds(1);

    // The classes a pass accepts: a key in one of them is a settled answer, not a failure to move it.
    private static readonly HashSet<string> Accepted = ["expired", "too_large", "null_not_cached", "unreadable", Unmappable, "short_ttl", "duplicate", "ambiguous"];

    private readonly string _group;
    private readonly ScanUnit _unit;
    private readonly long _moveId;
    private readonly string _identity;
    private readonly Func<CancellationToken, Task<bool>> _stillAllowed;
    private readonly IKeyMovePlane _plane;
    private readonly IGroupKeySpace _space;
    private readonly IReadOnlyDictionary<string, IMoveTarget> _targets;
    private readonly string _connectorPrefix;
    private readonly MoverOptions _options;
    private readonly IMoveRate _rate;
    private readonly TimeProvider _time;
    private readonly ThrottledAlerts _alerts;
    private readonly string _direction;
    private readonly string? _sweepPlan;
    private readonly IReadOnlySet<string>? _sweepCaches;
    private readonly MoveSide _side;
    private readonly string _token = MoveScripts.NewNonce();
    private readonly long? _s3At;
    private readonly KeyProgress? _progress;
    private long _renewedAt;
    private bool _alertedAmbiguity;

    public MoverUnitRunner(string group, ScanUnit unit, long moveId, string identity, Func<CancellationToken, Task<bool>> stillAllowed, IKeyMovePlane plane, IGroupKeySpace space, IReadOnlyDictionary<string, IMoveTarget> targets, string connectorPrefix, MoverOptions options, IMoveRate rate, TimeProvider time, ThrottledAlerts alerts, string direction = MoverPasses.Forward, long? s3At = null, string? sweepPlan = null, IReadOnlySet<string>? sweepCaches = null)
    {
        _s3At = s3At;
        _progress = sweepPlan is null && direction != DoneSweep.Confirm ? new KeyProgress(group, unit.Id) : null;
        (_group, _unit, _moveId, _identity, _stillAllowed, _plane, _space, _targets, _connectorPrefix, _options, _rate, _time, _alerts) = (group, unit, moveId, identity, stillAllowed, plane, space, targets, connectorPrefix, options, rate, time, alerts);
        _direction = direction;
        _sweepPlan = sweepPlan;
        _sweepCaches = sweepCaches;
        _side = direction == MoverPasses.Reverse ? MoveSide.Standard : MoveSide.InPlace;
    }

    /// <summary>Called each time a key closes the window of its batch, after which no other key starts; for tests.</summary>
    internal Action? BatchClosed { get; init; }

    /// <summary>Reads the generation that a confirming pass is bound to; null asks the server for its replication id.</summary>
    internal Func<IServer, CancellationToken, Task<ServerGeneration?>>? ReadGeneration { get; init; }

    public async Task RunAsync(CancellationToken cancellationToken)
    {
        RouterTelemetry.AddMoverUnits(1, _group);
        KeyMoveData? held = null;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    if (_plane.Data is not { } data || !data.IsConnected())
                    {
                        await Task.Delay(_options.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    held = data;

                    // Null when the pass ended without finishing, whether the lease is another runner's or the state moved on: look again soon.
                    var wait = await RunPassAsync(data, cancellationToken).ConfigureAwait(false);
                    await Task.Delay(wait ?? _options.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
                {
                    // Throttled per unit and exception type; the detail adds the message, which can differ on every failure.
                    var failure = $"{_unit.Id}: {ex.GetType().Name}";
                    _alerts.Raise(new KeyMoveAlert(_group, "mover_unit_failed", failure, () => $"{failure}: {ex.Message}"));
                    await Task.Delay(_options.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
                }
            }

            cancellationToken.ThrowIfCancellationRequested();
        }
        finally
        {
            RouterTelemetry.AddMoverUnits(-1, _group);
            _progress?.Stop();
            if (held is not null)
            {
                try
                {
                    await held.Scripts.LeaseReleaseAsync(held.Names.UnitLease(_group, _unit.Id), _token).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // The lease lapses by its own lifetime; a failed release must not keep the unit from stopping.
                    _ = ex;
                }
            }
        }
    }

    /// <summary>The target of <paramref name="cacheId"/>, or of its <paramref name="version"/> when the key is another live version's; null when there is none.</summary>
    internal static IMoveTarget? TargetOf(IReadOnlyDictionary<string, IMoveTarget> targets, string cacheId, string? version)
    {
        if (!targets.TryGetValue(cacheId, out var target))
        {
            return null;
        }

        return version is null ? target : target.ForVersion(version);
    }

    internal Task<TimeSpan?> RunOnceAsync(KeyMoveData data, CancellationToken cancellationToken) =>
        RunPassAsync(data, cancellationToken);

    private static bool SameEndpoint(string source, IServer server) =>
        source.StartsWith(server.EndPoint.ToString() + "#", StringComparison.Ordinal);

    // The endpoint and the run id of the server: a restart or a failover that keeps the endpoint changes the run id, and a cursor of the old run is of no use.
    // Null when the run id is not known, since a cursor can never be bound to a server that cannot be told from its restart.
    private static async Task<string?> SourceOfAsync(IServer server) => (await ReadSourceAsync(server).ConfigureAwait(false)).Source;

    // The same, with whether the server refused the read for good (admin mode, or an ACL that denies INFO or the script) rather than failed it for a moment.
    private static async Task<(string? Source, bool Refused)> ReadSourceAsync(IServer server)
    {
        string? runId;
        try
        {
            runId = await ServerInfo.BoundRunIdAsync(server, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException || RedisUtils.IsAdminModeRequired(ex) || RedisUtils.RefusesScript(ex))
        {
            // A refusal that stays is a RedisCommandException or a server error: neither derives from RedisException, and both end the read for good.
            return (null, RedisUtils.IsAdminModeRequired(ex) || RedisUtils.RefusesScript(ex));
        }

        return (runId is null ? null : $"{server.EndPoint}#{runId}", false);
    }

    // One pass of the unit from its stored cursor to the cursor's return to zero. Returns how long to wait before the next pass, or null when the pass ended without finishing.
    private async Task<TimeSpan?> RunPassAsync(KeyMoveData data, CancellationToken cancellationToken)
    {
        // Start a pass only in copying, in the runner's direction, with every node's acknowledgement. Re-read the state before every batch.
        if (!await _stillAllowed(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var names = data.Names;
        var cursorDirection = _sweepPlan is null ? _direction : DoneSweep.Replica;
        var pass = new PassKeys(data, names.UnitLease(_group, _unit.Id), names.UnitCursor(_group, _unit.Id, cursorDirection, _moveId), names.UnitPass(_group, _unit.Id, _direction, _moveId), (long)_options.LeaseTtl.TotalMilliseconds);
        var sent = _time.GetTimestamp();
        var code = await data.Scripts.LeaseAsync(pass.Lease, _token, pass.LeaseMs).ConfigureAwait(false);
        if (code == MoveScripts.LeaseHeldByAnother)
        {
            // Another runner reports the unit from here on, so this node stops counting it twice.
            _progress?.Stop();
            return null;
        }

        _renewedAt = sent;
        if (_sweepPlan is not null && PassRecord.IsCleanFor((string?)await data.Db.StringGetAsync(pass.Pass, Master).ConfigureAwait(false), _identity, _moveId, _sweepPlan))
        {
            await data.Scripts.LeaseReleaseAsync(pass.Lease, _token).ConfigureAwait(false);
            return _options.MoverPollInterval;
        }

        var patterns = _sweepPlan is null ? MoveScan.For(_space, _group, _side) : MoveScan.SweepFor(_space, _group);
        var (cursor, wait) = await OpenCursorAsync(pass, code, _sweepPlan ?? MoveScan.HashOf(patterns)).ConfigureAwait(false);
        if (cursor is null)
        {
            return wait;
        }

        _alertedAmbiguity = false;
        _progress?.Begin(full: cursor is { Pattern: 0, Cursor: "0" });
        VersionScan? versions = null;
        if (_sweepPlan is null)
        {
            versions = new VersionScan(_space, _group);
            await versions.ReadAsync(confirmDead: false, cancellationToken).ConfigureAwait(false);
        }

        var ownership = new PassOwnership(this, data, pass.Lease, pass.LeaseMs);
        return await ScanPassAsync(pass, cursor, patterns, versions, ownership, cancellationToken).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<TimeSpan?> ScanPassAsync(PassKeys pass, ScanCursor cursor, IReadOnlyList<MoveScan> patterns, VersionScan? versions, PassOwnership ownership, CancellationToken cancellationToken)
    {
        var data = pass.Data;
        var versionSkips = versions is null ? null : new Dictionary<(string Cache, string Reason), long>();
        var confirmationEvents = _direction == DoneSweep.Confirm ? data.ConnectionEvents() : (long?)null;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (!await CanScanAsync(pass, cancellationToken).ConfigureAwait(false))
            {
                return null;
            }

            var scan = await ScanAsync(data, cursor, patterns, cancellationToken).ConfigureAwait(false);
            if (scan is null)
            {
                // No verified run id: the pass does not scan, the unit is free for a runner that can verify one, and the next look tries again.
                _alerts.Raise(new KeyMoveAlert(_group, "mover_unit_unverified", $"{_unit.Id}: the run id of the server to scan is unknown, so the pass waits"));
                await data.Scripts.LeaseReleaseAsync(pass.Lease, _token).ConfigureAwait(false);
                return null;
            }

            var (next, keys, kind) = scan.Value;
            var tally = new Tally(_group, versionSkips, _progress);
            if (!await MoveBatchAsync(pass, versions?.Space ?? _space, keys, kind, tally, ownership, cancellationToken).ConfigureAwait(false))
            {
                await FlushAsync(data, tally).ConfigureAwait(false);
                return null;
            }

            var (continued, wait) = await EndBatchAsync(pass, next, patterns.Count, tally, versions, confirmationEvents, cancellationToken).ConfigureAwait(false);
            if (continued is null)
            {
                return wait;
            }

            cursor = continued;
            await Task.Delay(_options.MinScanInterval, _time, cancellationToken).ConfigureAwait(false);
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> CanScanAsync(PassKeys pass, CancellationToken cancellationToken) =>
        await _stillAllowed(cancellationToken).ConfigureAwait(false)
        && await RenewAsync(pass.Data, pass.Lease, pass.LeaseMs).ConfigureAwait(false)
        && await WaitWhilePausedAsync(pass, cancellationToken).ConfigureAwait(false);

    private async ValueTask<ScanCursor> ConfirmVersionCandidatesAsync(ScanCursor next, VersionScan versions, Tally tally, CancellationToken cancellationToken)
    {
        if (!tally.Unconfirmed || versions.Confirming)
        {
            return next;
        }

        await versions.ReadAsync(confirmDead: true, cancellationToken).ConfigureAwait(false);
        if (!versions.Confirming)
        {
            tally.Fail();
            return next;
        }

        // A takeover starts the confirmation again from zero. The first scan is never a clean pass.
        return ScanCursor.Start(_identity, next.Source, next.Patterns);
    }

    private async Task<bool> CanFinishAsync(ScanCursor next, int patternCount, VersionScan versions, CancellationToken cancellationToken)
    {
        if (next.Pattern < patternCount)
        {
            return true;
        }

        if (!versions.Ready || _space.CacheIds(_group).Any(cache => _plane.RulesFor(_group).IsManaged(cache) && versions.Space.HasMissingAnchor(cache)))
        {
            return false;
        }

        return !versions.Confirming || (await versions.IsCurrentAsync(cancellationToken).ConfigureAwait(false) && await _stillAllowed(cancellationToken).ConfigureAwait(false));
    }

    // The cursor to scan from: the stored one when it belongs to this identity and pattern list, else a new pass. Null, with how long to wait, when no pass may start.
    private async Task<(ScanCursor? Cursor, TimeSpan? Wait)> OpenCursorAsync(PassKeys pass, long leaseCode, string patternsHash)
    {
        var stored = await pass.Data.Db.StringGetAsync(pass.Cursor, Master).ConfigureAwait(false);
        var resumed = ScanCursor.Parse((string?)stored) is { } found && found.Identity == _identity && found.Patterns == patternsHash ? found : null;
        if (resumed is null)
        {
            return await StartPassAsync(pass, ScanCursor.Start(_identity, string.Empty, patternsHash)).ConfigureAwait(false);
        }

        if (leaseCode == MoveScripts.LeaseAcquired && !resumed.IsStart)
        {
            // A lapsed lease with a cursor behind it: this runner continues another's pass.
            RouterTelemetry.CountMoverLeaseTakeover(_group);
            await AddProgressAsync(pass.Data, "lease_takeovers", 1).ConfigureAwait(false);
        }

        return (resumed, null);
    }

    private async Task<(ScanCursor? Cursor, TimeSpan? Wait)> StartPassAsync(PassKeys pass, ScanCursor cursor)
    {
        // Passes of a unit start at least MoverPassInterval apart, whichever runner holds it: the life of a key counts it, so no clock of another node does.
        var pace = pass.Data.Names.UnitPace(_group, _unit.Id, _sweepPlan is null ? _direction : DoneSweep.Replica, _moveId);
        if (!await pass.Data.Db.StringSetAsync(pace, _token, _options.MoverPassInterval, When.NotExists, Master).ConfigureAwait(false))
        {
            var paced = await pass.Data.Db.StringGetWithExpiryAsync(pace, Master).ConfigureAwait(false);
            if (paced.Value != _token)
            {
                // The latest pass is another runner's, and it reports the unit.
                _progress?.Stop();
            }

            await pass.Data.Scripts.LeaseReleaseAsync(pass.Lease, _token).ConfigureAwait(false);
            return (null, paced.Expiry ?? _options.MoverPollInterval);
        }

        // The pass is stored as it starts, so a runner that dies before its first batch leaves a pass another can take, not a pace key that blocks the next.
        var step = await pass.Data.Scripts.UnitStepAsync(pass.Lease, pass.Cursor, pass.Pass, _token, pass.LeaseMs, cursor.Text, string.Empty, (long)_options.CursorLife.TotalMilliseconds, (long)_options.PassRecordLife.TotalMilliseconds).ConfigureAwait(false);
        return step == MoveScripts.UnitLeaseLost ? (null, null) : (cursor, null);
    }

    // Moves the keys of one batch, up to KeyConcurrency at a time. False when the pass must stop: the lease or the state was lost, or a key ended the batch.
    // The rate is charged before a key is started: its key, and the bytes of the value published before it, which the promotion recorded after its publish.
    // A key that stops the batch lets the keys already running finish, and no other starts, so the cursor never moves past a key that is still in flight.
    // Nothing waits while a fence or a marker is held, and the wait stays out of the mover's own timing.
    private async Task<bool> MoveBatchAsync(PassKeys pass, IGroupKeySpace scanSpace, List<string> keys, KeyMoveKind? kind, Tally tally, PassOwnership ownership, CancellationToken cancellationToken)
    {
        var renewal = new RenewalCount();
        var window = new KeyWindow(Math.Max(1, _options.KeyConcurrency), BatchClosed);
        var seen = new HashSet<string>(keys.Count, StringComparer.Ordinal);
        var paid = true;
        try
        {
            foreach (var key in keys)
            {
                cancellationToken.ThrowIfCancellationRequested();

                // A key SCAN returned twice runs after the first one has finished, as it did when the keys ran one by one.
                if (!await (seen.Add(key) ? window.AdmitAsync() : window.IdleAsync()).ConfigureAwait(false))
                {
                    break;
                }

                if (!await PayAsync(pass, 1, cancellationToken).ConfigureAwait(false))
                {
                    paid = false;
                    break;
                }

                window.Start(MoveOneKeyAsync(pass, scanSpace, key, kind, tally, ownership.ForKey(), renewal, cancellationToken));
            }
        }
        finally
        {
            await window.DrainAsync().ConfigureAwait(false);
        }

        window.ThrowFailure();

        // The last value of the batch is paid before the cursor moves on.
        return paid && !window.Stopped && await PayAsync(pass, 0, cancellationToken).ConfigureAwait(false);
    }

    private async Task<bool> MoveOneKeyAsync(PassKeys pass, IGroupKeySpace scanSpace, string key, KeyMoveKind? kind, Tally tally, IMoveOwnership ownership, RenewalCount renewal, CancellationToken cancellationToken)
    {
        if (kind is { } valueKind)
        {
            return await MoveWithRetryAsync(pass, scanSpace, key, valueKind, tally, ownership, renewal, cancellationToken).ConfigureAwait(false) != EndBatch;
        }

        return await MayMoveAsync(pass, renewal, cancellationToken).ConfigureAwait(false)
            && await SweepKeyAsync(pass.Data, key, tally).ConfigureAwait(false);
    }

    // A key the server refused for memory is tried once more when the backoff has ended, through the same checks; the retry runs CAP again, which asks the ownership first.
    // The second refusal is counted and left for the next pass.
    private async Task<long> MoveWithRetryAsync(PassKeys pass, IGroupKeySpace scanSpace, string key, KeyMoveKind kind, Tally tally, IMoveOwnership ownership, RenewalCount renewal, CancellationToken cancellationToken)
    {
        var retryOnOom = true;
        string? writtenCache = null;
        void ObserveWrite(string cache) => writtenCache = cache;
        while (true)
        {
            if (!await MayMoveAsync(pass, renewal, cancellationToken).ConfigureAwait(false))
            {
                return EndBatch;
            }

            var moved = await MoveKeyAsync(scanSpace, key, kind, tally, ownership, retryOnOom, ObserveWrite, cancellationToken).ConfigureAwait(false);
            if (moved != RetryOom)
            {
                if (moved != EndBatch && writtenCache is { } cache)
                {
                    KeyMoveTelemetry.CountWrittenAfterCopying(cache, _group);
                }

                return moved;
            }

            retryOnOom = false;
        }
    }

    private Action<long, long>? ObserveSourceTtlOf(string cacheId, Action<string> observeWrite)
    {
        if (_s3At is not { } s3At || _space.MaxSourceTtl(_group, cacheId) is not { } longest)
        {
            return null;
        }

        return (ttlMs, requestedAt) =>
        {
            if (S3Canary.WrittenAfterS3(ttlMs, requestedAt, s3At, longest))
            {
                observeWrite(cacheId);
            }
        };
    }

    // The pause comes first, and ownership is judged after it, so a key is never scheduled on an ownership or identity that was lost while paused.
    private async Task<bool> MayMoveAsync(PassKeys pass, RenewalCount renewal, CancellationToken cancellationToken)
    {
        if (!await WaitWhilePausedAsync(pass, cancellationToken).ConfigureAwait(false) || !HoldsLease() || !ActsUnderPass())
        {
            return false;
        }

        if (RenewalDue(renewal.Count()))
        {
            renewal.Reset();
            if (!await RenewAsync(pass.Data, pass.Lease, pass.LeaseMs).ConfigureAwait(false) || !await _stillAllowed(cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }

        _rate.Begin(_unit.Id);
        return true;
    }

    // Reserves the keys and the bytes the promotions have recorded since the last payment, and waits them out.
    private async Task<bool> PayAsync(PassKeys pass, int keys, CancellationToken cancellationToken)
    {
        var bytes = _rate.TakeDebt(_unit.Id);
        if (keys == 0 && bytes == 0)
        {
            return true;
        }

        return await PaceAsync(pass, _rate.Reserve(_unit.Id, keys, bytes), cancellationToken).ConfigureAwait(false);
    }

    // Waits out a reservation in poll-sized slices, renewing the lease and watching the state between them, so a long pace never outlives the lease; false when the unit must stop.
    // What is left is asked of the rate on each slice, so a reload that raises the rate shortens the wait, and a pause that begins during it is honoured.
    private async Task<bool> PaceAsync(PassKeys pass, TimeSpan delay, CancellationToken cancellationToken)
    {
        var slices = 0;
        while (delay >= ShortestWait)
        {
            var slice = delay < _options.MoverPollInterval ? delay : _options.MoverPollInterval;
            await Task.Delay(slice, _time, cancellationToken).ConfigureAwait(false);
            delay = _rate.Remaining(_unit.Id) ?? delay - slice;
            if (++slices == PacingReportedAfterSlices + 1)
            {
                RouterTelemetry.CountMoverPaused("pacing");
            }

            // The state is judged after every slice, the last one too, and the lease is renewed while the wait goes on or when a third of its life is spent.
            if (!await _stillAllowed(cancellationToken).ConfigureAwait(false)
                || ((delay >= ShortestWait || _time.GetElapsedTime(_renewedAt) >= _options.LeaseTtl / 3) && !await RenewAsync(pass.Data, pass.Lease, pass.LeaseMs).ConfigureAwait(false))
                || !await WaitWhilePausedAsync(pass, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }

        return true;
    }

    // Holds while the rate says pause, renewing the lease and watching the state; false when the unit must stop (the state moved on or the lease is no longer this runner's).
    private async Task<bool> WaitWhilePausedAsync(PassKeys pass, CancellationToken cancellationToken)
    {
        while (await _rate.PauseReasonAsync(_unit.Id, cancellationToken).ConfigureAwait(false) is not null)
        {
            // A pause can last as long as the move, so the refusal is reported while it lasts, not only once it ends.
            ReportHold();
            await Task.Delay(_options.MoverPollInterval, _time, cancellationToken).ConfigureAwait(false);
            if (!await _stillAllowed(cancellationToken).ConfigureAwait(false) || !await RenewAsync(pass.Data, pass.Lease, pass.LeaseMs).ConfigureAwait(false))
            {
                return false;
            }
        }

        ReportHold();
        return true;
    }

    // A health read neither admin mode nor a script can make holds no unit; the alert says the unit runs at its start rate, once for the group however many units and passes hold.
    // The rate names each hold episode once, so the alert is not throttled again: a throttled one would be gone for good.
    private void ReportHold()
    {
        if (_rate.HoldDetail(_unit.Id) is { } hold && _rate.FirstHold(_group))
        {
            _alerts.RaiseNow(new KeyMoveAlert(_group, AimdMoveRate.AdminUnavailableAlert, hold));
        }
    }

    private bool RenewalDue(int sinceRenewal) => sinceRenewal >= _options.RenewEveryKeys || _time.GetElapsedTime(_renewedAt) >= _options.LeaseTtl / 3;

    // Stores the cursor after the batch, so a crash resumes from it; the batch's keys are idempotent, so the rescan of a half-moved one costs time only.
    // Returns the cursor of the next batch, or null with how long to wait when the pass finished or the lease was lost.
    private async Task<(ScanCursor? Cursor, TimeSpan? Wait)> EndBatchAsync(PassKeys pass, ScanCursor next, int patternCount, Tally tally, VersionScan? versions, long? confirmationEvents, CancellationToken cancellationToken)
    {
        if (confirmationEvents is { } events && (pass.Data.ConnectionEvents() != events
            || await ConfirmSourceAsync(_unit.Primary, cancellationToken).ConfigureAwait(false) != next.Source))
        {
            // Discard the cursor too, since an event may leave the same CLIENT ID visible.
            await RestartSweepCursorAsync(pass, next.Patterns).ConfigureAwait(false);
            return (null, null);
        }

        var clean = true;
        if (versions is not null)
        {
            next = await ConfirmVersionCandidatesAsync(next, versions, tally, cancellationToken).ConfigureAwait(false);
            clean = await CanFinishAsync(next, patternCount, versions, cancellationToken).ConfigureAwait(false);
            if (next.Pattern >= patternCount && clean)
            {
                tally.ConfirmVersionSkips();
            }
        }

        next = next with { Failed = next.Failed + tally.Failed };
        var finished = next.Pattern >= patternCount;
        var checkpoint = versions?.Confirming == true ? ScanCursor.Start(_identity, next.Source, next.Patterns) : next;

        // The counters are written before the pass is recorded, so a finished pass is never seen with its counts missing.
        await FlushAsync(pass.Data, tally).ConfigureAwait(false);
        var step = await pass.Data.Scripts.UnitStepAsync(
            pass.Lease,
            pass.Cursor,
            pass.Pass,
            _token,
            pass.LeaseMs,
            finished ? string.Empty : checkpoint.Text,

            // A pass in which a key failed is not a pass: no record, and the next pass starts from zero.
            finished && clean && next.Failed == 0 && !tally.Unconfirmed ? PassRecord.Text(_identity, _moveId, _time.GetUtcNow().ToUnixTimeMilliseconds(), 0, next.Source, next.Patterns) : string.Empty,
            (long)_options.CursorLife.TotalMilliseconds,
            (long)_options.PassRecordLife.TotalMilliseconds).ConfigureAwait(false);
        if (step == MoveScripts.UnitLeaseLost)
        {
            return (null, null);
        }

        if (finished)
        {
            _progress?.End();

            // The unit is free for another runner while this one waits for the next pass.
            await pass.Data.Scripts.LeaseReleaseAsync(pass.Lease, _token).ConfigureAwait(false);
            return (null, _options.MoverPassInterval);
        }

        return (next, null);
    }

    private Task<long> RestartSweepCursorAsync(PassKeys pass, string patterns)
    {
        var restart = ScanCursor.Start(_identity, string.Empty, patterns).Text;
        return pass.Data.Scripts.UnitStepAsync(pass.Lease, pass.Cursor, pass.Pass, _token, pass.LeaseMs, restart, string.Empty, (long)_options.CursorLife.TotalMilliseconds, (long)_options.PassRecordLife.TotalMilliseconds);
    }

    private bool HoldsLease() => _time.GetElapsedTime(_renewedAt) < _options.LeaseTtl;

    private bool ActsUnderPass() =>
        _plane.RulesFor(_group).Acting is { } acting && acting.Id == _identity
        && (_sweepPlan is null ? acting.State == KeyMoveStates.Copying && acting.Direction == _direction : acting.State == KeyMoveStates.Done && !acting.Swept);

    // A lease that has to be taken again, not extended, lapsed under this runner, so another may have run the unit since.
    private async Task<bool> RenewAsync(KeyMoveData data, RedisKey lease, long leaseMs)
    {
        var sent = _time.GetTimestamp();
        if (await data.Scripts.LeaseAsync(lease, _token, leaseMs).ConfigureAwait(false) != MoveScripts.LeaseRenewed)
        {
            return false;
        }

        _renewedAt = sent;
        return true;
    }

    // One SCAN call, bound to the server that issues the cursor: a cursor of another server, a restarted one or another pattern list starts the pass from zero.
    private async Task<(ScanCursor Next, List<string> Keys, KeyMoveKind? Kind)?> ScanAsync(KeyMoveData data, ScanCursor at, IReadOnlyList<MoveScan> patterns, CancellationToken cancellationToken)
    {
        var (server, named) = await ChooseScanServerAsync(at, cancellationToken).ConfigureAwait(false);
        if (named is not { } source)
        {
            return null;
        }

        // A stored position is resumed only under the verified server that issued it; one with no server named is no position to resume.
        if ((at.Source.Length > 0 && at.Source != source) || (at.Source.Length == 0 && !at.IsStart))
        {
            at = ScanCursor.Start(_identity, source, at.Patterns);
        }

        at = at with { Source = source };
        if (at.Pattern >= patterns.Count)
        {
            return (at, [], default);
        }

        RedisResult reply;
        try
        {
            reply = await ExecuteScanAsync(server, data, at, patterns, cancellationToken).ConfigureAwait(false);
        }
        catch (RedisException) when (!ReferenceEquals(server, _unit.Primary))
        {
            // A replica cursor is never sent to the primary: the pass starts again from zero there and stays there.
            if (await SourceOfAsync(_unit.Primary).ConfigureAwait(false) is not { } primarySource)
            {
                return null;
            }

            at = ScanCursor.Start(_identity, primarySource, at.Patterns);
            reply = await ExecuteScanAsync(_unit.Primary, data, at, patterns, cancellationToken).ConfigureAwait(false);
        }

        var keys = MasterScanner.ReadScanReply(reply, _connectorPrefix, out var cursor);
        return (cursor == "0" ? at with { Pattern = at.Pattern + 1, Cursor = "0" } : at with { Cursor = cursor }, keys, patterns[at.Pattern].Kind);
    }

    private async Task<string?> ConfirmSourceAsync(IServer server, CancellationToken cancellationToken)
    {
        var id = (long)await server.ExecuteAsync("CLIENT", "ID").WaitAsync(cancellationToken).ConfigureAwait(false);
        var read = ReadGeneration?.Invoke(server, cancellationToken) ?? DoneSweep.GenerationAsync(server, null, cancellationToken);
        return await read.ConfigureAwait(false) is { } generation
            ? $"{server.EndPoint}#{generation.RunId}#{generation.ReplicationId}#{id}"
            : null;
    }

    // The server the pass scans and its endpoint and run id, null when the run id cannot be read.
    private async Task<(IServer Server, string? Source)> ChooseScanServerAsync(ScanCursor at, CancellationToken cancellationToken)
    {
        if (_direction == DoneSweep.Confirm)
        {
            return (_unit.Primary, await ConfirmSourceAsync(_unit.Primary, cancellationToken).ConfigureAwait(false));
        }

        var server = at.Source.Length > 0 && SameEndpoint(at.Source, _unit.Primary) ? _unit.Primary : _unit.ScanServer;
        var (named, refused) = await ReadSourceAsync(server).ConfigureAwait(false);
        if (named is not null || !refused || ReferenceEquals(server, _unit.Primary))
        {
            return (server, named);
        }

        // A replica that refuses the read of its run id cannot be told from its restart, so the pass scans the primary, whose run id is read over the same connection the start checked.
        return (_unit.Primary, await SourceOfAsync(_unit.Primary).ConfigureAwait(false));
    }

    private Task<RedisResult> ExecuteScanAsync(IServer server, KeyMoveData data, ScanCursor at, IReadOnlyList<MoveScan> patterns, CancellationToken cancellationToken)
    {
        var scan = patterns[at.Pattern];
        var pattern = KeyComposer.EscapeGlob(_connectorPrefix) + scan.Pattern;
        object[] arguments = scan.Kind is null
            ? [at.Cursor, "MATCH", pattern, "COUNT", _options.ScanCount]
            : [at.Cursor, "MATCH", pattern, "COUNT", _options.ScanCount, "TYPE", scan.RedisType];
        return server.ExecuteAsync(data.Db.Database, "SCAN", arguments).WaitAsync(cancellationToken);
    }

    private async Task<bool> SweepKeyAsync(KeyMoveData data, string key, Tally tally)
    {
        var inspection = _space.InspectForSweep(_group, key);
        if (inspection.Owners is not [var cacheId] || _sweepCaches?.Contains(cacheId) != true)
        {
            return true;
        }

        if (!inspection.Map().Movable)
        {
            tally.Skip(cacheId, Unmappable);
            return true;
        }

        if (await data.Scripts.SourceDeleteAsync(key, data.Names.ControlFor(_group, key), _identity).ConfigureAwait(false) is not (0 or 1))
        {
            return false;
        }

        if (_direction == DoneSweep.Replica)
        {
            // Even a key that no longer exists on the primary makes this replica pass nonempty.
            tally.Fail();
        }

        return true;
    }

    // Check ownership and key mapping before promotion. EndBatch ends the batch, RetryOom asks for one more try of the key, and anything else is the bytes published.
    private async Task<long> MoveKeyAsync(IGroupKeySpace scanSpace, string key, KeyMoveKind kind, Tally tally, IMoveOwnership ownership, bool retryOnOom, Action<string> observeWrite, CancellationToken cancellationToken)
    {
        var inspection = scanSpace.Inspect(_group, _side, key, kind);
        var owners = inspection.Owners;
        if (owners.Count == 0)
        {
            RecordVersionBlockers(inspection, tally);
            return 0;
        }

        if (owners.Count > 1)
        {
            tally.Skip(string.Join('+', owners), "ambiguous");
            if (!_alertedAmbiguity)
            {
                _alertedAmbiguity = true;
                _plane.Alert(_group, "ambiguous_ownership", $"{string.Join(" and ", owners)} own '{key}', which the mover leaves alone");
            }

            return 0;
        }

        var cacheId = owners[0];
        if (!_plane.RulesFor(_group).IsManaged(cacheId))
        {
            return 0;
        }

        if (scanSpace.HasMissingAnchor(cacheId))
        {
            tally.Skip(cacheId, RegisteredKeySpace.MissingVersionAnchor);
            return 0;
        }

        if (TargetOf(_targets, cacheId, inspection.Version) is not { } target)
        {
            _alerts.Raise(new KeyMoveAlert(_group, "mover_no_target", cacheId));
            tally.Skip(cacheId, "no_target");
            return 0;
        }

        if (inspection.Map() is not { Movable: true, Caller: { } caller })
        {
            tally.Skip(cacheId, Unmappable);
            return 0;
        }

        var started = _time.GetTimestamp();
        var result = await MoveOneAsync(target, caller, cacheId, ownership, observeWrite, cancellationToken).ConfigureAwait(false);
        _rate.Observed(_unit.Id, result, _time.GetElapsedTime(started));
        if (retryOnOom && string.Equals(result.SkipReason, "oom", StringComparison.Ordinal))
        {
            return RetryOom;
        }

        if (result.Moved)
        {
            tally.Moved(cacheId);
        }
        else if (result.SkipReason == MoveResult.OwnershipLost)
        {
            // Not this runner's key any more: nothing is counted, and the batch ends so the next owner takes it.
            return EndBatch;
        }
        else if (result.SkipReason is { } reason)
        {
            tally.Skip(cacheId, reason);

            // A unit admitted under another identity means the state moved on: nothing more of this batch is promoted.
            if (reason == "identity")
            {
                return EndBatch;
            }
        }

        return result.Bytes;
    }

    private void RecordVersionBlockers(KeyInspection inspection, Tally tally)
    {
        var rules = _plane.RulesFor(_group);
        if (inspection.DeadVersionOf is { } dead && rules.IsManaged(dead))
        {
            tally.DeferVersionSkip(dead, DryRunClasses.DeadVersion);
        }

        if (inspection.ObsoleteStandardOf is { } obsolete && rules.IsManaged(obsolete))
        {
            tally.DeferVersionSkip(obsolete, DryRunClasses.ObsoleteStandardKey);
        }

        foreach (var blocker in inspection.Blockers)
        {
            if (!rules.IsManaged(blocker.Cache))
            {
                continue;
            }

            if (blocker.Code == RegisteredKeySpace.UnconfirmedVersion)
            {
                tally.Unconfirmed = true;
            }
            else if (blocker.Code == RegisteredKeySpace.MissingVersionAnchor)
            {
                tally.Skip(blocker.Cache, blocker.Code);
            }
        }
    }

    private ValueTask<MoveResult> MoveOneAsync(IMoveTarget target, string caller, string cacheId, IMoveOwnership ownership, Action<string> observeWrite, CancellationToken cancellationToken) =>
        _side == MoveSide.Standard
            ? target.MoveBackAsync(caller, _identity, ownership, cancellationToken)
            : target.MoveAsync(caller, _space.MoveMinTtl(_group, cacheId), _identity, ownership, ObserveSourceTtlOf(cacheId, observeWrite), cancellationToken);

    private async Task FlushAsync(KeyMoveData data, Tally tally)
    {
        foreach (var (field, count) in tally.Counts)
        {
            await AddProgressAsync(data, field, count).ConfigureAwait(false);
        }
    }

    private async Task AddProgressAsync(KeyMoveData data, string field, long count)
    {
        try
        {
            await data.Db.HashIncrementAsync(data.Names.Progress(_group), field, count, Master).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // The counters of the hash are a report, not a record the move depends on.
            _ = ex;
        }
    }

    // The lease as one key's promotion sees it: valid locally and in the state it started under, and renewed when a third of its life is spent.
    private sealed class PassOwnership(MoverUnitRunner runner, KeyMoveData data, RedisKey lease, long leaseMs)
    {
        public bool StillHeld => runner.HoldsLease() && runner.ActsUnderPass();

        public async ValueTask<bool> HoldsAsync(CancellationToken cancellationToken)
        {
            if (!runner.HoldsLease() || !runner.ActsUnderPass())
            {
                return false;
            }

            if (runner._time.GetElapsedTime(runner._renewedAt) < runner._options.LeaseTtl / 3)
            {
                return true;
            }

            // Each await can outlast the lease, so what it answered is judged again before it is believed.
            if (!await runner.RenewAsync(data, lease, leaseMs).ConfigureAwait(false) || !runner.HoldsLease() || !runner.ActsUnderPass())
            {
                return false;
            }

            return await runner._stillAllowed(cancellationToken).ConfigureAwait(false) && runner.HoldsLease() && runner.ActsUnderPass();
        }

        public void Owe(long bytes) => runner._rate.Owe(runner._unit.Id, bytes);

        /// <summary>The ownership one key's promotion sees: the pass's lease, with a publish recorded once for the key.</summary>
        public IMoveOwnership ForKey() => new KeyOwnership(this);

        private sealed class KeyOwnership(PassOwnership pass) : IMoveOwnership
        {
            private bool _recorded;

            public bool StillHeld => pass.StillHeld;

            public ValueTask<bool> HoldsAsync(CancellationToken cancellationToken) => pass.HoldsAsync(cancellationToken);

            public void Published(long bytes)
            {
                if (!_recorded)
                {
                    _recorded = true;
                    pass.Owe(bytes);
                }
            }
        }
    }

    // Counts of the keys of one batch; the keys that run together report into it, so each change is taken one at a time.
    private sealed class Tally(string group, Dictionary<(string Cache, string Reason), long>? versionSkips, KeyProgress? progress)
    {
        private readonly Lock _gate = new();
        private int _failed;
        private volatile bool _unconfirmed;

        public Dictionary<string, long> Counts { get; } = [];

        /// <summary>Keys the pass could not settle: any skip outside the accepted classes.</summary>
        public int Failed => Volatile.Read(ref _failed);

        public bool Unconfirmed
        {
            get => _unconfirmed;
            set => _unconfirmed = value;
        }

        public void Fail() => Interlocked.Increment(ref _failed);

        public void DeferVersionSkip(string cache, string reason)
        {
            var skip = (cache, reason);
            var skips = versionSkips!;
            lock (_gate)
            {
                skips[skip] = skips.GetValueOrDefault(skip) + 1;
            }
        }

        public void ConfirmVersionSkips()
        {
            foreach (var ((cache, reason), count) in versionSkips!)
            {
                RouterTelemetry.CountMoverSkipped(cache, group, reason, count);
                Add("skipped:" + reason, count);
            }
        }

        public void Moved(string cacheId)
        {
            RouterTelemetry.CountMoverMoved(cacheId, group);
            lock (_gate)
            {
                progress?.Found(cacheId, moved: true);
            }

            Add("moved");
        }

        public void Skip(string cacheId, string reason)
        {
            RouterTelemetry.CountMoverSkipped(cacheId, group, reason);
            Add("skipped:" + reason);
            if (!Accepted.Contains(reason))
            {
                Fail();
                lock (_gate)
                {
                    progress?.Found(cacheId, moved: false);
                }
            }
        }

        private void Add(string field, long count = 1)
        {
            lock (_gate)
            {
                Counts[field] = Counts.GetValueOrDefault(field) + count;
            }
        }
    }

    // The keys of a batch moved since the lease was last renewed; the keys that run together count into it.
    private sealed class RenewalCount
    {
        private int _keys;

        public int Count() => Interlocked.Increment(ref _keys);

        public void Reset() => Volatile.Write(ref _keys, 0);
    }

    // The keys of a batch that run together: a start waits for a free place, a key that ends the batch or fails closes the window, and the drain waits for the keys left.
    private sealed class KeyWindow(int width, Action? closed)
    {
        private readonly List<Task> _running = [];
        private readonly Lock _gate = new();
        private ExceptionDispatchInfo? _failure;
        private volatile bool _stopped;

        public bool Stopped => _stopped;

        // False when a key has ended the batch, so no other starts.
        public async Task<bool> AdmitAsync()
        {
            _running.RemoveAll(static task => task.IsCompleted);
            while (_running.Count >= width)
            {
                await Task.WhenAny(_running).ConfigureAwait(false);
                _running.RemoveAll(static task => task.IsCompleted);
            }

            return !_stopped;
        }

        // Waits for the running keys, so the next one starts alone; false when a key has ended the batch.
        public async Task<bool> IdleAsync()
        {
            await Task.WhenAll(_running).ConfigureAwait(false);
            _running.Clear();
            return !_stopped;
        }

        public void Start(Task<bool> key) => _running.Add(Watch(key));

        public Task DrainAsync() => Task.WhenAll(_running);

        public void ThrowFailure() => _failure?.Throw();

        private async Task Watch(Task<bool> key)
        {
            try
            {
                if (!await key.ConfigureAwait(false))
                {
                    Close();
                }
            }
            catch (Exception ex)
            {
                lock (_gate)
                {
                    _failure ??= ExceptionDispatchInfo.Capture(ex);
                }

                Close();
            }
        }

        private void Close()
        {
            _stopped = true;
            closed?.Invoke();
        }
    }

    // The keys one pass of the unit writes, on the connection it runs on.
    private sealed record PassKeys(KeyMoveData Data, RedisKey Lease, RedisKey Cursor, RedisKey Pass, long LeaseMs);
}
