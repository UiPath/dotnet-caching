using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    private static TimeSpan? LongestBound(TimeSpan? first, TimeSpan? second) => first is { } bound && !(second > bound) ? first : second;

    private async ValueTask<SourceMoveWriteAdmission?> AcquireMoveWriteAsync(CancellationToken cancellationToken) =>
        _p.SourceLayout is IClearableKeyMoveSource<T> source
            ? await SourceMoveWriteAdmission.AcquireAsync(source, _p.Clock, _p.SourceTimeout, _p.SettleWithin(), cancellationToken).ConfigureAwait(false)
            : null;

    private bool SourceReadPlanIsCurrent(KeyMovePlan plan)
    {
        var current = PlanFor(write: false);
        return current.Mode == plan.Mode && current.Act?.Id == plan.Act?.Id && current.Act?.State == plan.Act?.State &&
            current.Act?.Direction == plan.Act?.Direction && current.Rules.Reads == plan.Rules.Reads;
    }

    private async ValueTask<TResult> ReadAdmittedSourceAsync<TState, TResult>(TState state, Func<KeyMoveClient<T>, TState, KeyMovePlan, CancellationToken, ValueTask<TResult>> read, TResult unavailable, CancellationToken token)
    {
        for (var attempt = 0; attempt <= _options.MaxReruns; attempt++)
        {
            token.ThrowIfCancellationRequested();
            var plan = PlanFor(write: false);
            var active = plan.Mode == KeyMoveMode.Plain ? null : _p.Plane.Enter(_p.Group, promotion: false);
            using var unit = active ?? _p.Plane.EnterIdle(_p.Group);
            var result = active is null
                ? await ReadIdleSourceAsync(ct => read(this, state, plan, ct), unavailable, token).ConfigureAwait(false)
                : await read(this, state, plan, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (SourceReadPlanIsCurrent(plan))
            {
                return result;
            }
        }

        return unavailable;
    }

    private async ValueTask<TResult> ReadIdleSourceAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> read, TResult unavailable, CancellationToken token)
    {
        try
        {
            return await RunIdleSourceAsync(read, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            return unavailable;
        }
    }

    private async ValueTask<TResult> RunIdleSourceAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> operation, CancellationToken token)
    {
        using var budget = new CancellationTokenSource(_p.SourceTimeout, _p.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        var bounded = linked.Token;
        bounded.ThrowIfCancellationRequested();
        // A synchronous adapter stall must also be bounded by the source timeout.
        var call = Task.Run(
            async () =>
            {
                bounded.ThrowIfCancellationRequested();
                return await operation(bounded).ConfigureAwait(false);
            },
            CancellationToken.None);
        try
        {
            return await call.WaitAsync(bounded).ConfigureAwait(false);
        }
        finally
        {
            call.Forget();
        }
    }

    private void HoldSourceAdmission(string key, TimeSpan? resultBound, TimeSpan? adapterBound, AdmittedUnit unit)
    {
        var bound = LongestBound(resultBound, adapterBound) ?? _p.SettleWithin();
        if (_p.SettleSourceAdmission is { } settle)
        {
            settle(key, bound, unit);
        }
        else
        {
            PendingMutations.ReleaseAdmissionAsync(unit, _p.Clock, _p.Clock.After(bound)).Forget();
        }
    }

    // Every idle Library-route adapter operation takes the same admission. Active writes use the
    // client's existing admitted forms. An adapter call already dispatched settles under its original admission.
    private sealed class AdmittedSourcePath(KeyMoveClient<T> client, IPathClient<T> adapter) : IPathClient<T>
    {
        public TimeSpan? SettleWithin => adapter.SettleWithin;

        public ValueTask<PathRead<T>> ReadAsync(string key, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.ReadAsync(key, ct), cancellationToken, read: true);

        public ValueTask<WriteResult> SetAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.SetAsync(key, value, deadline, ct), cancellationToken);

        public ValueTask<AddResult> TryCreateAsync(string key, T value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.TryCreateAsync(key, value, deadline, ct), cancellationToken);

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.RemoveAsync(key, ct), cancellationToken);

        public ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.FillAsync(key, value, deadline, stored, ct), cancellationToken);

        public ValueTask<TryAddResult<T>> TryAddAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.TryAddAsync(key, value, deadline, ct), cancellationToken);

        public ValueTask<SwapResult<T>> SetIfChangedAsync(string key, T? value, IEqualityComparer<T> comparer, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.SetIfChangedAsync(key, value, comparer, deadline, ct), cancellationToken);

        public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.RefreshAsync(key, expiry, ct), cancellationToken);

        public ValueTask<FillResult<T>> TryFillAsync(string key, T? value, DateTimeOffset? deadline, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.TryFillAsync(key, value, deadline, ct), cancellationToken);

        public ValueTask<bool?> ContainsAsync(string key, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.ContainsAsync(key, ct), cancellationToken, read: true);

        public ValueTask<TimeSpan?> TimeToLiveAsync(string key, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.TimeToLiveAsync(key, ct), cancellationToken, read: true);

        public ValueTask<DateTimeOffset?> ExpireTimeAsync(string key, CancellationToken cancellationToken) =>
            RunAsync(key, (path, ct) => path.ExpireTimeAsync(key, ct), cancellationToken, read: true);

        private static (bool Unknown, TimeSpan? Bound) GetSettlement<TResult>(TResult result) => result switch
        {
            WriteResult { Outcome: WriteOutcome.Unknown } write => (true, write.SettleWithin),
            AddResult { Outcome: AddOutcome.Unknown } add => (true, add.SettleWithin),
            TryAddResult<T> { Kind: TryAddKind.Failed, Failure: { Outcome: WriteOutcome.Unknown } failure } => (true, failure.SettleWithin),
            SwapResult<T> { Write: { Outcome: WriteOutcome.Unknown } write } => (true, write.SettleWithin),
            FillResult<T> { Outcome: FillOutcome.Failed } => (true, null),
            _ => default,
        };

        private async ValueTask<TResult> RunAsync<TResult>(string key, Func<IPathClient<T>, CancellationToken, ValueTask<TResult>> operation, CancellationToken token, bool read = false)
        {
            for (var attempt = 0; attempt <= client._options.MaxReruns; attempt++)
            {
                token.ThrowIfCancellationRequested();
                var unit = client.EnterIdleSourceOperation(write: !read, out var plan);
                if (unit is null)
                {
                    return await operation(client, token).ConfigureAwait(false);
                }

                var result = await RunAdmittedAsync(key, unit, operation, read, token).ConfigureAwait(false);
                if (!read || client.SourceReadPlanIsCurrent(plan))
                {
                    return result;
                }
            }

            throw client.Unavailable();
        }

        private async ValueTask<TResult> RunAdmittedAsync<TResult>(string key, AdmittedUnit admitted, Func<IPathClient<T>, CancellationToken, ValueTask<TResult>> operation, bool read, CancellationToken token)
        {
            AdmittedUnit? unit = admitted;
            var dispatched = false;
            try
            {
                var result = await client.RunIdleSourceAsync(
                    ct =>
                    {
                        Volatile.Write(ref dispatched, true);
                        ct.ThrowIfCancellationRequested();
                        return operation(adapter, ct);
                    },
                    token).ConfigureAwait(false);
                if (!read && GetSettlement(result) is (true, var bound))
                {
                    client.HoldSourceAdmission(key, bound, adapter.SettleWithin, admitted);
                    unit = null;
                }

                return result;
            }
            catch (OperationCanceledException) when (!read && Volatile.Read(ref dispatched))
            {
                client.HoldSourceAdmission(key, null, adapter.SettleWithin, admitted);
                unit = null;
                throw;
            }
            finally
            {
                unit?.Dispose();
            }
        }
    }
}
