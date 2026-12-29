namespace UiPath.Caching.Migration;

internal sealed partial class RoutedHashCache<T>
{
    private delegate ValueTask<WriteResult> Command(IHashPathClient<T> client, CancellationToken token);

    private static Loaded Unanswered(HashRead<T> read, string[]? fields, Route route) =>
        new(fields is null ? HashRead<T>.Of(ReadOutcome.Absent) with { Evidence = read.Evidence } : read, route, InPlaceUnreadable: read.InPlaceUnreadable) { Unread = read.Kind };

    private static Loaded WithoutAnswer(Route route) => new(HashRead<T>.Of(ReadOutcome.Unavailable), route, NoAnswer: true) { Unread = ReadOutcome.Unavailable };

    /// <summary>The hash as the active path reads it, falling back as the string path does. A call that got no answer says so, and what its generator makes is not stored.</summary>
    private async Task<Loaded> ReadAsync(string key, string[]? fields, Route route, CancellationToken cancellationToken)
    {
        var name = _registration.Name;
        var group = _registration.Group;
        HashRead<T> first;
        try
        {
            first = await Client(route).ReadAsync(key, fields, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            first = HashRead<T>.Of(ReadOutcome.Unavailable);
        }

        if (first.Kind is ReadOutcome.Found or ReadOutcome.Absent)
        {
            return Answered(first, route);
        }

        if (first.Kind == ReadOutcome.Unreadable)
        {
            RouterTelemetry.CountUnreadable(name, group, route.Path, route.Reason);
        }
        else
        {
            RouterTelemetry.CountUnavailable(name, group, route.Path, route.Reason);
            if (route.Path == RoutePath.Source)
            {
                return Unanswered(first, fields, route);
            }
        }

        // In bypass the library is not asked, whatever the source said.
        if (route.Bypass)
        {
            return Unanswered(first, fields, route);
        }

        if (route.NoFallback || !MayFallBack(route))
        {
            return first.Kind == ReadOutcome.Unavailable ? WithoutAnswer(route) : Unanswered(first, fields, route);
        }

        return await ReadOtherAsync(key, fields, route, first, cancellationToken).ConfigureAwait(false);
    }

    private async Task<Loaded> ReadOtherAsync(string key, string[]? fields, Route route, HashRead<T> first, CancellationToken cancellationToken)
    {
        var firstUnavailable = first.Kind == ReadOutcome.Unavailable;
        HashRead<T> second;
        try
        {
            second = await Client(route.Other).ReadAsync(key, fields, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            second = HashRead<T>.Of(ReadOutcome.Unavailable);
        }

        if (second.Kind == ReadOutcome.Found)
        {
            RouterTelemetry.CountRedisHit(_registration.Name, _registration.Group, route.Other, Route.OtherClientRead);
            return new Loaded(second, route);
        }

        if (second.Stops)
        {
            return new Loaded(second, route);
        }

        if (second.Kind == ReadOutcome.Unreadable)
        {
            RouterTelemetry.CountUnreadable(_registration.Name, _registration.Group, route.Other, Route.OtherClientUnreadable);
        }
        else if (second.Kind == ReadOutcome.Unavailable)
        {
            RouterTelemetry.CountUnavailable(_registration.Name, _registration.Group, route.Other, Route.OtherClientRead);
        }

        // The library could not answer and the source gave no answer either, or one that cannot be told from a miss.
        if (firstUnavailable && second.Kind is ReadOutcome.Unreadable or ReadOutcome.Unavailable)
        {
            return WithoutAnswer(route);
        }

        // The library just failed, so what the generator makes goes to the source first; the library stays the fallback when the source refuses to send.
        var write = firstUnavailable && route.Path == RoutePath.Library && MayFallBack(route) ? new Route(RoutePath.Source, Route.OtherClientRead) : route;
        return Unanswered(second with { Evidence = first.Evidence }, fields, write) with { Unread = first.Kind };
    }

    private Loaded Answered(HashRead<T> read, Route route)
    {
        if (read.Kind == ReadOutcome.Found)
        {
            RouterTelemetry.CountRedisHit(_registration.Name, _registration.Group, route.Path, route.Reason);
        }

        return new Loaded(read, route) { Unread = read.NotAsked ? ReadOutcome.Unavailable : null };
    }

    private async ValueTask<WriteOutcome> MutateAsync(string key, Route route, Command command, Func<KeyState, bool>? validate, CancellationToken cancellationToken, Func<bool>? finalFill = null)
    {
        // Before anything is sent: nothing to settle.
        cancellationToken.ThrowIfCancellationRequested();
        if (route.Stopped)
        {
            return WriteOutcome.NotSent;
        }

        await _fence.EnterWriteAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var state = _keys.Acquire(key);
            try
            {
                await state.Lock.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    return validate is not null && !validate(state)
                        ? WriteOutcome.NotSent
                        : await SendAsync(key, route, command, state, finalFill, cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    state.Lock.Release();
                }
            }
            finally
            {
                _keys.Release(key, state);
            }
        }
        finally
        {
            _fence.ExitWrite();
        }
    }

    private async ValueTask<WriteOutcome> SendAsync(string key, Route captured, Command command, KeyState state, Func<bool>? finalFill, CancellationToken cancellationToken)
    {
        var route = _core.Revalidate(_cutover, captured);
        var client = Client(route);
        var result = await CommandAsync(client, key, route, command, state, cancellationToken).ConfigureAwait(false);

        // A fill that lost to a stored hash was sent and answered: the other client must not write over the winner. One held to what two copies showed goes to no client that cannot check it.
        if (result.Outcome == WriteOutcome.NotSent && !route.Bypass && !route.NoFallback && finalFill?.Invoke() != true && MayFallBack(route))
        {
            // A token cancelled before the library sent anything must not reach the other client: that command would be sent already cancelled.
            cancellationToken.ThrowIfCancellationRequested();
            client = Client(route.Other);
            route = route with { Path = route.Other };
            result = await CommandAsync(client, key, route, command, state, cancellationToken).ConfigureAwait(false);
        }

        Settle(key, result, route, client, state);
        return result.Outcome;
    }

    private async ValueTask<WriteResult> CommandAsync(IHashPathClient<T> client, string key, Route route, Command command, KeyState state, CancellationToken cancellationToken)
    {
        try
        {
            return await command(client, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancelled in flight: the command may still land, for as long as its client says.
            Settle(key, client.SettleWithin is { } within ? WriteResult.UnknownWithin(within) : WriteOutcome.Unknown, route, client, state);
            throw;
        }
        catch (Exception ex) when (Faulted(ex, route, cancellationToken))
        {
            // The command may have landed: the caller settles it as a write of unknown outcome.
            return client.SettleWithin is { } within ? WriteResult.UnknownWithin(within) : WriteOutcome.Unknown;
        }
    }

    // A store fault of a client step is counted, logged and answered. The caller's own error or cancellation is thrown.
    private bool Faulted(Exception exception, Route route, CancellationToken cancellationToken)
    {
        if (!ClientFaults.Answers(exception, cancellationToken))
        {
            return false;
        }

        RouterTelemetry.CountClientFault(_registration.Name, _registration.Group, route);
        _core.LogClientFault(_registration.Name, exception);
        return true;
    }

    private bool Unserved(Exception exception, Route route, CancellationToken cancellationToken) =>
        exception is CacheUnavailableException || Faulted(exception, route, cancellationToken);

    /// <summary>A write of unknown outcome keeps the key pending until it can no longer land; any write that was sent ends the loads that began before it.</summary>
    private void Settle(string key, WriteResult result, Route route, IHashPathClient<T> client, KeyState state)
    {
        if (result.Outcome == WriteOutcome.NotSent)
        {
            return;
        }

        if (result.Outcome == WriteOutcome.Unknown)
        {
            var window = result.SettleWithin is { } settle && settle > _registration.PendingWindow ? settle : _registration.PendingWindow;
            var held = client.SettledAsync(key);

            // The sentinel is told by reference: no real task, even a completed one, stands for it.
            _pending.Begin(key, window, ReferenceEquals(held, PathClientTasks.NoPendingRetry) ? null : held);
            RouterTelemetry.CountPending(_registration.Name, _registration.Group, route);
        }

        _library.KeyChanged(key);
        state.Advance();
        _flights.TryRemove(key, out _);
    }
}
