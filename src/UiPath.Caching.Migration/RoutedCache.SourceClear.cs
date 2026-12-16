using System.Globalization;
using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

// Not in the generic type: each constructed type would parse its own copy (S2743).
file static class SourceClearFormats
{
    internal static readonly CompositeFormat ClearNotAttested = CompositeFormat.Parse("Cache '{0}' can clear its in-place source during a key move only after KeyMoveBuilder.AttestSharedSourceFence: every writer of the source must take its shared clear fence.");
}

internal sealed partial class RoutedCache<T>
{
    private static async Task ReleaseLateClearAsync(Task<ISourceClearLease?> acquisition)
    {
        if (await acquisition.ConfigureAwait(false) is { } lease)
        {
            await lease.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async Task ReleaseAfterScanAsync(ISourceClearLease lease, Task scan)
    {
        // The caller can stop waiting, but the scan must end before either writer fence reopens.
        await scan.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        _fence.ExitClear();
        await lease.DisposeAsync().ConfigureAwait(false);
    }

    private async ValueTask ClearInPlaceAsync(IInPlaceSourceCache<T> source, CancellationToken cancellationToken)
    {
        if (!source.CanClear)
        {
            throw ClearDisabled();
        }

        using var admission = new ClearAdmission(_core.Admit());
        if (source is IKeyMoveSource<T> && (_moveManaged || _library is KeyMoveClient<T>))
        {
            if (source is not IClearableKeyMoveSource<T>)
            {
                throw ClearDisabled();
            }

            if (!_sourceClearAttested)
            {
                throw new NotSupportedException(string.Format(CultureInfo.InvariantCulture, SourceClearFormats.ClearNotAttested, _registration.Name));
            }

            admission.Move = (_library as KeyMoveClient<T>)?.TryEnterIdleSourceOperation()
                ?? throw new NotSupportedException($"Cache '{_registration.Name}' can clear its in-place source only when its key move is idle.");
        }

        var lease = await EnterSourceClearAsync(source, admission, cancellationToken).ConfigureAwait(false);
        await ScanAndReleaseAsync(lease, admission, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<ISourceClearLease> EnterSourceClearAsync(IInPlaceSourceCache<T> source, ClearAdmission admission, CancellationToken cancellationToken)
    {
        try
        {
            await WithinAsync(_core.SourceTimeout, token => _fence.EnterClearAsync(token), cancellationToken).ConfigureAwait(false);
            try
            {
                await WithinAsync(_core.PendingDeadline, token => WhenPendingSettledAsync().WaitAsync(token), cancellationToken).ConfigureAwait(false);
                ISourceClearLease? lease = null;
                await WithinAsync(_core.SourceTimeout, async token => lease = await AcquireSourceClearAsync(source, admission, token).ConfigureAwait(false), cancellationToken).ConfigureAwait(false);
                return lease!;
            }
            catch
            {
                _fence.ExitClear();
                throw;
            }
        }
        catch (TimeoutException ex)
        {
            throw new TimeoutException($"The in-place source for cache '{_registration.Name}' did not drain writers or authorize clear in time.", ex);
        }
    }

    // Each step has its own bound, so a pending write's longer window does not use up the time left to acquire the clear.
    private async Task WithinAsync(TimeSpan bound, Func<CancellationToken, Task> step, CancellationToken cancellationToken)
    {
        using var budget = new CancellationTokenSource(bound, _core.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);
        try
        {
            await step(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException ex) when (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("A step of the source clear did not finish in its bound.", ex);
        }
    }

    private async ValueTask<ISourceClearLease> AcquireSourceClearAsync(IInPlaceSourceCache<T> source, ClearAdmission admission, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var acquisition = Task.Run(async () => await source.AcquireClearAsync(token).ConfigureAwait(false), token);
        try
        {
            return await acquisition.WaitAsync(token).ConfigureAwait(false) ?? throw ClearDisabled();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            admission.ReleaseAsync(() => ReleaseLateClearAsync(acquisition)).Forget();
            throw;
        }
    }

    private async ValueTask ScanAndReleaseAsync(ISourceClearLease lease, ClearAdmission admission, CancellationToken cancellationToken)
    {
        using var budget = new CancellationTokenSource(_registration.ClearScanTimeout ?? TimeSpan.FromMinutes(5), _core.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);
        var token = linked.Token;
        var scan = Task.Run(() => ClearAuthorizedAsync(lease, token), token);
        var scanned = false;
        var released = false;
        try
        {
            await scan.WaitAsync(token).ConfigureAwait(false);
            scanned = true;
        }
        catch (OperationCanceledException ex) when (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The in-place source for cache '{_registration.Name}' did not finish its clear scan in time.", ex);
        }
        finally
        {
            var release = admission.ReleaseAsync(() => ReleaseAfterScanAsync(lease, scan));
            try
            {
                released = await BoundedStop.CompletesAsync(release, _core.SourceTimeout, _core.Clock).ConfigureAwait(false);
            }
            catch (Exception ex) when (!scanned && ex is not OutOfMemoryException)
            {
                // Preserve the primary scan error or cancellation.
            }
        }

        if (!released)
        {
            throw new TimeoutException($"The in-place source for cache '{_registration.Name}' did not release its clear lease in time.");
        }
    }

    private async Task ClearAuthorizedAsync(ISourceClearLease lease, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        await ClearLocalAndPublishAsync().ConfigureAwait(false);
        try
        {
            token.ThrowIfCancellationRequested();
            if (!await lease.TryClearAsync(token).ConfigureAwait(false))
            {
                throw ClearDisabled();
            }
        }
        finally
        {
            await ClearLocalAndPublishAsync().ConfigureAwait(false);
        }
    }

    private NotSupportedException ClearDisabled() => new($"The in-place source for cache '{_registration.Name}' has disabled clear or cannot fence its writers.");

    private async ValueTask ClearLegacyAsync(CancellationToken cancellationToken)
    {
        var source = _registration.Source ?? throw NoSource.ClearRefused(_registration.Name);
        if (_library.Moving)
        {
            throw new NotSupportedException($"Cache '{_registration.Name}' cannot be cleared by the router while its group's keys move: the move has its own clear, which closes the cache's gate on both sides.");
        }

        Route route = default;
        var stampPending = LibraryStampPending;
        using var admission = stampPending ? Admit(out route) : _core.Admit();
        if (stampPending)
        {
            _core.RequireSourceForUnstampedClear(_cutover, route, _registration.Name);
        }

        cancellationToken.ThrowIfCancellationRequested();
        var started = !stampPending;
        if (started)
        {
            await ClearLocalAndPublishAsync().ConfigureAwait(false);
        }

        try
        {
            // Writes of this cache that are under way finish first and none starts until the own clear ends, so none lands in the middle of the scan.
            await _fence.EnterClearAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (!started)
                {
                    if (LibraryStampPending)
                    {
                        _core.RequireSourceForUnstampedClear(_cutover, route, _registration.Name);
                    }

                    started = true;
                    await ClearLocalAndPublishAsync().ConfigureAwait(false);
                }

                await source.ClearAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _fence.ExitClear();
            }

            // The writes of this node reach its own version only, so the sweep of the other versions holds none of them back.
            if (_versions?.Others is { Length: > 0 } others && _versionedKeys is { } keys)
            {
                await keys.SweepAsync(LibraryStampPending ? null : _sweep, others, _registration.Name, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (started)
            {
                await ClearLocalAndPublishAsync().ConfigureAwait(false);
            }
        }
    }

    private ValueTask ClearOwnAsync(CancellationToken cancellationToken) =>
        _inPlaceSource is { } source ? ClearInPlaceAsync(source, cancellationToken) : ClearLegacyAsync(cancellationToken);

    // The unit held for the whole Clear keeps this node from acknowledging a newer state, so a move cannot start or step past a Clear under way.
    private async ValueTask ClearInstanceCacheAsync(InstanceMoveClient<T> instance, CancellationToken cancellationToken)
    {
        using var held = instance.AdmitClear();
        if (held?.State.State == KeyMoveStates.Off)
        {
            await ClearOwnAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await ClearInstanceAsync(instance, held, cancellationToken).ConfigureAwait(false);
    }

    // Every key of the cache on either instance goes through the move's delete program between the two events; the fence holds this node's writes of the cache back meanwhile.
    // The scan budget bounds how long this node's writes of the cache are held back.
    private async ValueTask ClearInstanceAsync(InstanceMoveClient<T> instance, InstanceAdmission? held, CancellationToken cancellationToken)
    {
        using var admission = _core.Admit();
        cancellationToken.ThrowIfCancellationRequested();
        var started = instance.StartClear(held);
        using var budget = new CancellationTokenSource(_registration.ClearScanTimeout ?? TimeSpan.FromMinutes(5), _core.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, budget.Token);
        var token = linked.Token;
        await ClearLocalAndPublishAsync().ConfigureAwait(false);
        try
        {
            await _fence.EnterClearAsync(token).ConfigureAwait(false);
            try
            {
                // A write of this node that ended unknown settles first, so it cannot land after its key is deleted.
                await WhenPendingSettledAsync().WaitAsync(token).ConfigureAwait(false);
                await instance.ClearAsync(started, token).ConfigureAwait(false);
            }
            finally
            {
                _fence.ExitClear();
            }
        }
        catch (OperationCanceledException ex) when (budget.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The Clear of cache '{_registration.Name}' did not finish in time, so it stopped holding back the cache's writes.", ex);
        }
        finally
        {
            await ClearLocalAndPublishAsync().ConfigureAwait(false);
        }
    }

    private sealed class ClearAdmission(Admission admission) : IDisposable
    {
        private bool _releaseStarted;

        public AdmittedUnit? Move { get; set; }

        public Task ReleaseAsync(Func<Task> release)
        {
            // Shutdown keeps the source connection alive until cleanup finishes, even after the caller times out.
            var pending = Task.Run(
                async () =>
                {
                    using var admitted = admission;
                    using var move = Move;
                    await release().ConfigureAwait(false);
                },
                CancellationToken.None);
            _releaseStarted = true;
            return pending;
        }

        public void Dispose()
        {
            if (!_releaseStarted)
            {
                Move?.Dispose();
                admission.Dispose();
            }
        }
    }
}
