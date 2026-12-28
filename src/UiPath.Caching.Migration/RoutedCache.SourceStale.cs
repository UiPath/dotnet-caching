using System.Runtime.ExceptionServices;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    private bool MayServeSourceStale => _inPlaceSource is not null && StaleCopy.Wanted(_registration.SourcePolicy);

    private static bool CanUseSourceFallback(Exception error, CancellationToken token) =>
        !token.IsCancellationRequested && error is not OutOfMemoryException;

    private static CacheExpiry FactoryExpiry(GeneratedValue<T> value) =>
        value.Expiration is { } at ? CacheExpiry.At(at) : CacheExpiry.Default;

    private static async Task<SourceFactoryResult> CallSourceFactoryAsync<TArg>(TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken token)
    {
        if (expiring is null)
        {
            return new(await plain!(argument, token).ConfigureAwait(false), expiry);
        }

        var generated = await expiring(argument, token).ConfigureAwait(false);
        return new(generated.Value, FactoryExpiry(generated), Storage: generated.Storage);
    }

    // Caller cancellation stays synchronous until the registration is detached for a late fill.
    private static CancellationTokenRegistration LinkSourceFactoryToCaller(CancellationTokenSource owner, CancellationToken token) =>
        token.UnsafeRegister(static (state, _) => ((CancellationTokenSource)state!).Cancel(), owner);

    private static async Task CancelSourceFactoryAsync(CancellationTokenSource owner)
    {
        using var generation = owner;
        await generation.CancelAsync().ConfigureAwait(false);
    }

    private FillMark ReadMark(LocalKey key, Route route) =>
        (route.Tier && _registration.LocalCap > TimeSpan.Zero) || MayServeSourceStale
            ? _core.Tier.Capture(key, _epoch)
            : default;

    private async ValueTask<SourceFactoryResult> LoadSourceCandidateAsync<TArg>(SourceFactoryRead read, TArg argument, Func<TArg, CancellationToken, Task<T?>>? plain, Func<TArg, CancellationToken, Task<GeneratedValue<T>>>? expiring, CacheExpiry expiry, CancellationToken token)
    {
        var policy = _registration.SourcePolicy!;
        var owner = CancellationTokenSource.CreateLinkedTokenSource(_core.StopToken);
        var caller = LinkSourceFactoryToCaller(owner, token);
        Task<SourceFactoryResult>? running = null;
        SourceFactoryResult result;
        var keepRunning = false;
        try
        {
            running = FactoryTimeout.RunAsync(
                (Argument: argument, Plain: plain, Expiring: expiring, Expiry: expiry),
                static (call, ct) => CallSourceFactoryAsync(call.Argument, call.Plain, call.Expiring, call.Expiry, ct),
                policy.FactoryTimeout,
                new CacheKey(read.Key.Key),
                _registration.Name,
                NullTelemetryProvider.Instance,
                owner.Token,
                clock: _core.Clock);
            result = await AwaitSourceFactoryAsync(read, running, policy, token).ConfigureAwait(false);
            if (!result.FromStorage)
            {
                return result;
            }

            var accepted = CanConsumeSourceFallback(read, result, token);
            if (!accepted && SourceObservationChanged(read.Key, read.Mark, read.State, read.Guard))
            {
                var winner = await ReadSourceWinnerAsync(read, token).ConfigureAwait(false);
                if (winner.FromStorage)
                {
                    return winner;
                }
            }

            if (result.Failure is not null)
            {
                return result;
            }

            if (!accepted)
            {
                return await AwaitOriginalSourceFactoryAsync(read, running, token).ConfigureAwait(false);
            }

            keepRunning = true;
        }
        finally
        {
            running?.Forget();
            await caller.DisposeAsync().ConfigureAwait(false);
            if (!keepRunning)
            {
                CancelSourceFactoryAsync(owner).Forget();
            }
        }

        var handedOff = StoreLateSourceFactoryAsync(read, running, owner);
        handedOff.Forget();
        return result with { HandedOff = handedOff };
    }

    private bool CanConsumeSourceFallback(SourceFactoryRead read, SourceFactoryResult result, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (SourceObservationChanged(read.Key, read.Mark, read.State, read.Guard))
        {
            return false;
        }

        return result.Stale is { } stale
            ? TryServeSourceStale(stale, read.Key, read.Mark, pointRead: false, token, out _)
            : result.Expiry.Deadline is not { } expiration || expiration > _core.Clock.GetUtcNow();
    }

    private async ValueTask<SourceFactoryResult> ReadSourceWinnerAsync(SourceFactoryRead read, CancellationToken token)
    {
        var mark = _core.Tier.Capture(read.Key, _epoch);
        var guard = new FillGuard(read.State.Generation, mark.Epoch);
        var latest = await ReadSourceFallbackPathAsync(read.Key.Key, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        return latest.Kind == ReadOutcome.Found &&
            !SourceObservationChanged(read.Key, mark, read.State, guard) && !SourceHitExpired(latest, _core.Clock.GetUtcNow())
            ? new SourceFactoryResult(latest.Value, default, FromStorage: true)
            : default;
    }

    private async ValueTask<SourceFactoryResult> AwaitSourceFactoryAsync(SourceFactoryRead read, Task<SourceFactoryResult> running, CachePolicy policy, CancellationToken token)
    {
        ExceptionDispatchInfo? failure = null;
        try
        {
            if (await CompletedWithinSourceBudgetAsync(read.Candidate, running, policy, token).ConfigureAwait(false))
            {
                return await running.WaitAsync(token).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (CanUseSourceFallback(ex, token))
        {
            failure = ExceptionDispatchInfo.Capture(ex);
        }

        var fallback = await ConfirmSourceFallbackAsync(read.Key, read.Mark, read.State, read.Guard, token).ConfigureAwait(false);
        if (fallback.FromStorage)
        {
            return fallback with { Failure = failure };
        }

        if (failure is not null)
        {
            if (SourceObservationChanged(read.Key, read.Mark, read.State, read.Guard))
            {
                var winner = await ReadSourceWinnerAsync(read, token).ConfigureAwait(false);
                if (winner.FromStorage)
                {
                    return winner;
                }
            }

            failure.Throw();
        }

        return await AwaitOriginalSourceFactoryAsync(read, running, token).ConfigureAwait(false);
    }

    private async ValueTask<SourceFactoryResult> AwaitOriginalSourceFactoryAsync(SourceFactoryRead read, Task<SourceFactoryResult> running, CancellationToken token)
    {
        try
        {
            return await running.WaitAsync(token).ConfigureAwait(false);
        }
        catch (Exception ex) when (CanUseSourceFallback(ex, token) && SourceObservationChanged(read.Key, read.Mark, read.State, read.Guard))
        {
            var winner = await ReadSourceWinnerAsync(read, token).ConfigureAwait(false);
            if (winner.FromStorage)
            {
                return winner;
            }

            throw;
        }
    }

    private async ValueTask<bool> CompletedWithinSourceBudgetAsync(SourceStaleCandidate<T> candidate, Task running, CachePolicy policy, CancellationToken token)
    {
        if (running.IsCompleted || policy.FailSafeTimeout is not { Ticks: > 0 } delay || !candidate.CanServe(policy, _core.Clock.GetUtcNow()))
        {
            return true;
        }

        using var stopTimer = CancellationTokenSource.CreateLinkedTokenSource(token);
        var soft = Task.Delay(delay, _core.Clock, stopTimer.Token);
        var first = await Task.WhenAny(running, soft).WaitAsync(token).ConfigureAwait(false);
        await stopTimer.CancelAsync().ConfigureAwait(false);
        return first == running;
    }

    private async Task<T?> StoreLateSourceFactoryAsync(SourceFactoryRead read, Task<SourceFactoryResult> running, CancellationTokenSource owner)
    {
        using var generation = owner;
        var state = _keys.Acquire(read.Key.Key);
        try
        {
            var result = await running.WaitAsync(_core.StopToken).ConfigureAwait(false);
            if (result.Value is not { } value || !ReferenceEquals(state, read.State))
            {
                return result.Value;
            }

            if (result.Storage != GeneratedStorage.Both)
            {
                KeepScoped(read.Key, read.Mark, read.Write.Tier, value, result.Expiry, result.Storage);
                return value;
            }

            using var admission = Admit(out var current);
            if (current.Stopped)
            {
                return value;
            }

            var fill = new FillBox<T> { ObservedStale = read.Candidate, ReadIn = read.Guard.ReadIn };
            await FillAsync(read.Key.Key, value, result.Expiry, read.Write, read.Guard, fill, _core.StopToken).ConfigureAwait(false);
            if (fill.GuardRejected)
            {
                return (await ReadGuardedSourceFillAsync(read.Key.Key, read.Key, value, state, _core.StopToken).ConfigureAwait(false)).Read.Value;
            }

            return TryKeepFillWinner(read.Key, read.Mark, read.Write.Tier, fill, _core.StopToken, out var winner) ? winner : value;
        }
        finally
        {
            _keys.Release(read.Key.Key, state);
        }
    }

    private async ValueTask<SourceFactoryResult> ConfirmSourceFallbackAsync(LocalKey key, FillMark mark, KeyState state, FillGuard guard, CancellationToken token)
    {
        var read = await ReadConfirmedSourceFallbackAsync(key, mark, state, guard, token).ConfigureAwait(false);
        if (read is not { } found)
        {
            return default;
        }

        return new SourceFactoryResult(found.Value, found.Expiration is { } at ? CacheExpiry.At(at) : default, FromStorage: true, found.Stale);
    }

    private async ValueTask<PathRead<T>?> ReadConfirmedSourceFallbackAsync(LocalKey key, FillMark mark, KeyState state, FillGuard guard, CancellationToken token)
    {
        if (SourceObservationChanged(key, mark, state, guard))
        {
            return null;
        }

        var read = await ReadSourceFallbackPathAsync(key.Key, token).ConfigureAwait(false);
        return ConfirmedSourceRead(read, key, mark, state, guard, token);
    }

    private async ValueTask<PathRead<T>> ReadSourceFallbackPathAsync(string key, CancellationToken token)
    {
        using var admission = Admit(out var route);
        var client = Client(route);
        return client is KeyMoveClient<T> move
            ? await move.ConfirmSourceFallbackAsync(key, token).ConfigureAwait(false)
            : await client.ReadAsync(key, token).ConfigureAwait(false);
    }

    private bool SourceObservationChanged(LocalKey key, FillMark mark, KeyState state, FillGuard guard) =>
        FillGuardChanged(state, guard) || !_core.Tier.IsCurrent(key, mark, _epoch);

    private PathRead<T>? ConfirmedSourceRead(PathRead<T> read, LocalKey key, FillMark mark, KeyState state, FillGuard guard, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (SourceObservationChanged(key, mark, state, guard))
        {
            return null;
        }

        if (read.Kind == ReadOutcome.Found && !SourceHitExpired(read, _core.Clock.GetUtcNow()))
        {
            return read;
        }

        return TryServeSourceStale(read.Stale, key, mark, pointRead: false, token, out _) ? read : null;
    }

    private bool TryServeSourceStale(SourceStaleCandidate<T>? candidate, LocalKey key, FillMark mark, bool pointRead, CancellationToken token, out T? value)
    {
        value = null;
        if (candidate is null)
        {
            return false;
        }

        token.ThrowIfCancellationRequested();
        if (_registration.SourcePolicy is not { } policy || !StaleCopy.Wanted(policy) || (pointRead && !StaleRead.Wanted(policy)) ||
            !_core.Tier.IsCurrent(key, mark, _epoch) || !candidate.CanServe(policy, _core.Clock.GetUtcNow()))
        {
            return false;
        }

        value = candidate.Value;
        return true;
    }

    private readonly record struct SourceFactoryRead(LocalKey Key, KeyState State, FillMark Mark, FillGuard Guard, Route Write, SourceStaleCandidate<T> Candidate);

    private readonly record struct SourceFactoryResult(T? Value, CacheExpiry Expiry, bool FromStorage = false, SourceStaleCandidate<T>? Stale = null, ExceptionDispatchInfo? Failure = null, Task<T?>? HandedOff = null, GeneratedStorage Storage = GeneratedStorage.Both);
}
