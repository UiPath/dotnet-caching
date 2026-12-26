using System.Collections.Concurrent;

namespace UiPath.Caching.Broadcast;

internal sealed partial class KeyedSubject<T>(ILogger logger, TimeSpan? slowObserverThreshold = null, TimeProvider? clock = null) : IEventSubject<T> where T : IEvent
{
    // Per key, its observer, or its observers as an array replaced whole on every change under the keyed lock: readers take the value as it is. One token per entry is the norm, so one observer is held without an array.
    private readonly ConcurrentDictionary<string, object> _keyedObservers = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<IObserver<T>, byte> _broadcastObservers = new();
    private readonly Lock _keyedLock = new();

    private readonly ILogger _logger = logger;
    private readonly TimeSpan _slowObserverThreshold = slowObserverThreshold ?? TimeSpan.MaxValue;
    private readonly TimeProvider _clock = clock ?? TimeProvider.System;
    private volatile bool _completed;
    // Replaced whole under the keyed lock, so a dispatch reads it without allocating.
    private volatile IObserver<T>[] _firstObservers = [];

    // Told after the observers of the event's key and before the observers with no place: one of them stands in for the keyed observers of many keys.
    private volatile IObserver<T>[] _afterKeyObservers = [];

    public IDisposable Subscribe(IObserver<T> observer) =>
        Add(observer, out var key) ? new Subscription(this, key, observer) : Disposable.Empty;

    public void OnNext(T value)
    {
        if (_completed)
        {
            return;
        }

        if (value.Type == KnownEventTypes.TopicInvalidated)
        {
            // An observer that reads the event gets it; every other one is told that events were lost, as before.
            Expire(MissedEventsReason.Lost, value, carried: true);
            return;
        }

        foreach (var first in _firstObservers)
        {
            SafeOnNext(first, value);
        }

        // Looked up after the first observers: a token that subscribes before they return is told.
        var key = value.Key;
        if (key != null && _keyedObservers.TryGetValue(key, out var observers))
        {
            foreach (var observer in new Observers(observers))
            {
                SafeOnNext(observer, value);
            }
        }

        foreach (var after in _afterKeyObservers)
        {
            SafeOnNext(after, value);
        }

        foreach (var kvp in _broadcastObservers)
        {
            SafeOnNext(kvp.Key, value);
        }
    }

    public void OnCompleted()
    {
        _completed = true;

        // Taken and cleared in one step under the keyed lock, so the observers taken are this call's to complete. One registered before is taken here; one registered after sees the flag and completes itself.
        KeyValuePair<string, object>[] keyed;
        lock (_keyedLock)
        {
            keyed = [.. _keyedObservers];
            _keyedObservers.Clear();
        }

        foreach (var (_, observers) in keyed)
        {
            foreach (var observer in new Observers(observers))
            {
                SafeOnCompleted(observer);
            }
        }

        foreach (var first in _firstObservers)
        {
            CompleteIfRemoved(null, first);
        }

        foreach (var after in _afterKeyObservers)
        {
            CompleteIfRemoved(null, after);
        }

        foreach (var kvp in _broadcastObservers)
        {
            CompleteIfRemoved(null, kvp.Key);
        }
    }

    public void Dispose() => OnCompleted();

    /// <summary>Expires every <see cref="IMissedEventsObserver"/> observer and keeps it subscribed.</summary>
    public void Invalidate(MissedEventsReason reason) => Expire(reason, default!, carried: false);

    /// <summary>Subscribes with no subscription object. The observer leaves through <see cref="Detach"/>.</summary>
    internal void Attach(ITopicObserver<T> observer) => Add(observer, out _);

    /// <summary>Removes an observer that <see cref="Attach"/> added. Removing one that already left does nothing.</summary>
    internal void Detach(ITopicObserver<T> observer) => TryRemove(observer.Key, observer);

    /// <summary>
    /// Subscribes an observer that stands in for the keyed observers of many keys. It is told every event and every loss where they are:
    /// after the observers with a place and the observers of the event's key, and before the observers with no place.
    /// </summary>
    internal IDisposable SubscribeAfterKeys(IObserver<T> observer)
    {
        if (_completed)
        {
            SafeOnCompleted(observer);
            return Disposable.Empty;
        }

        lock (_keyedLock)
        {
            if (Array.IndexOf(_afterKeyObservers, observer) < 0)
            {
                _afterKeyObservers = [.. _afterKeyObservers, observer];
            }
        }

        return CompletedMeanwhile(null, observer) ? Disposable.Empty : new Subscription(this, null, observer);
    }

    private static object Append(object current, IObserver<T> added)
    {
        if (current is IObserver<T> single)
        {
            return single.Equals(added) ? current : new[] { single, added };
        }

        var observers = (IObserver<T>[])current;
        return Array.IndexOf(observers, added) >= 0 ? current : (IObserver<T>[])[.. observers, added];
    }

    /// <summary>Walks every observer: with <paramref name="carried"/> one that is an <see cref="IInvalidationEventObserver"/> gets <paramref name="invalidation"/> as an event, any other is expired.</summary>
    private void Expire(MissedEventsReason reason, T invalidation, bool carried)
    {
        if (_completed)
        {
            return;
        }

        foreach (var first in _firstObservers)
        {
            Tell(first, reason, invalidation, carried);
        }

        foreach (var observers in _keyedObservers.Values)
        {
            foreach (var observer in new Observers(observers))
            {
                Tell(observer, reason, invalidation, carried);
            }
        }

        foreach (var after in _afterKeyObservers)
        {
            Tell(after, reason, invalidation, carried);
        }

        foreach (var kvp in _broadcastObservers)
        {
            Tell(kvp.Key, reason, invalidation, carried);
        }
    }

    private void Tell(IObserver<T> observer, MissedEventsReason reason, T invalidation, bool carried)
    {
        if (carried && observer is IInvalidationEventObserver)
        {
            SafeOnNext(observer, invalidation);
        }
        else
        {
            SafeInvalidate(observer, reason);
        }
    }

    /// <summary>False when the subject is complete: the observer was completed and is not subscribed.</summary>
    private bool Add(IObserver<T> observer, out string? key)
    {
        if (_completed)
        {
            key = null;
            SafeOnCompleted(observer);
            return false;
        }

        // Completion may run while this registers: checked again after, and whoever removes the observer completes it, once.
        var topic = observer as ITopicObserver<T>;
        key = topic?.Key;
        if (key is not null)
        {
            lock (_keyedLock)
            {
                _keyedObservers.AddOrUpdate(
                    key,
                    static (_, added) => added,
                    static (_, current, added) => Append(current, added),
                    observer);
            }

            return !CompletedMeanwhile(key, observer);
        }

        if (topic is not null)
        {
            lock (_keyedLock)
            {
                if (Array.IndexOf(_firstObservers, observer) < 0)
                {
                    _firstObservers = [.. _firstObservers, observer];
                }
            }
        }
        else
        {
            _broadcastObservers.TryAdd(observer, 0);
        }

        return !CompletedMeanwhile(null, observer);
    }

    private bool CompletedMeanwhile(string? key, IObserver<T> observer)
    {
        if (!_completed)
        {
            return false;
        }

        CompleteIfRemoved(key, observer);
        return true;
    }

    private void CompleteIfRemoved(string? key, IObserver<T> observer)
    {
        if (TryRemove(key, observer))
        {
            SafeOnCompleted(observer);
        }
    }

    private void SafeOnNext(IObserver<T> observer, T value)
    {
        var start = _clock.GetTimestamp();
        try
        {
            observer.OnNext(value);
        }
        catch (Exception ex)
        {
            LogObserverOnNextFailed(ex, value.Id);
        }
        var elapsed = _clock.GetElapsedTime(start);
        if (elapsed > _slowObserverThreshold)
        {
            LogObserverSlow(observer.GetType().FullName, elapsed.TotalMilliseconds, value.Id);
        }
    }

    private void SafeInvalidate(IObserver<T> observer, MissedEventsReason reason)
    {
        if (observer is not IMissedEventsObserver missed)
        {
            return;
        }

        try
        {
            missed.OnEventsMissed(reason);
        }
        catch (Exception ex)
        {
            LogObserverInvalidateFailed(ex);
        }
    }

    private void SafeOnCompleted(IObserver<T> observer)
    {
        try
        {
            observer.OnCompleted();
        }
        catch (Exception ex)
        {
            LogObserverOnCompletedFailed(ex);
        }
    }

    /// <summary>True when the observer was subscribed, so whoever removes it owns its completion.</summary>
    private bool TryRemove(string? key, IObserver<T> observer)
    {
        if (key is null)
        {
            return observer is ITopicObserver<T> ? TryRemoveFirst(observer) : _broadcastObservers.TryRemove(observer, out _) || TryRemoveAfterKeys(observer);
        }

        lock (_keyedLock)
        {
            if (!_keyedObservers.TryGetValue(key, out var value))
            {
                return false;
            }

            if (value is IObserver<T> single)
            {
                return single.Equals(observer) && _keyedObservers.TryRemove(key, out _);
            }

            var current = (IObserver<T>[])value;
            var index = Array.IndexOf(current, observer);
            if (index < 0)
            {
                return false;
            }

            if (current.Length == 1)
            {
                _keyedObservers.TryRemove(key, out _);
            }
            else if (current.Length == 2)
            {
                _keyedObservers[key] = current[1 - index];
            }
            else
            {
                var rest = new IObserver<T>[current.Length - 1];
                Array.Copy(current, rest, index);
                Array.Copy(current, index + 1, rest, index, rest.Length - index);
                _keyedObservers[key] = rest;
            }

            return true;
        }
    }

    private bool TryRemoveFirst(IObserver<T> observer)
    {
        lock (_keyedLock)
        {
            var current = _firstObservers;
            var index = Array.IndexOf(current, observer);
            if (index < 0)
            {
                return false;
            }

            _firstObservers = [.. current[..index], .. current[(index + 1)..]];
            return true;
        }
    }

    private bool TryRemoveAfterKeys(IObserver<T> observer)
    {
        if (_afterKeyObservers.Length == 0)
        {
            return false;
        }

        lock (_keyedLock)
        {
            var current = _afterKeyObservers;
            var index = Array.IndexOf(current, observer);
            if (index < 0)
            {
                return false;
            }

            _afterKeyObservers = [.. current[..index], .. current[(index + 1)..]];
            return true;
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Observer threw in OnNext for event {EventId}; continuing with remaining observers.")]
    private partial void LogObserverOnNextFailed(Exception ex, string? eventId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Observer threw in OnCompleted; continuing.")]
    private partial void LogObserverOnCompletedFailed(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Observer threw in OnEventsMissed; continuing.")]
    private partial void LogObserverInvalidateFailed(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Slow observer {Observer} took {ElapsedMs} ms in OnNext for event {EventId}.")]
    private partial void LogObserverSlow(string? observer, double elapsedMs, string? eventId);

    /// <summary>A key's observers, held as one observer or as an array, enumerated without allocating.</summary>
    internal readonly struct Observers(object value)
    {
        public Enumerator GetEnumerator() => new(value);

        public struct Enumerator(object value)
        {
            private int _index = -1;

            public IObserver<T> Current { get; private set; } = default!;

            public bool MoveNext()
            {
                _index++;
                if (value is IObserver<T> single)
                {
                    Current = single;
                    return _index == 0;
                }

                var all = (IObserver<T>[])value;
                if (_index >= all.Length)
                {
                    return false;
                }

                Current = all[_index];
                return true;
            }
        }
    }

    private sealed class Subscription(KeyedSubject<T> subject, string? key, IObserver<T> observer) : IDisposable
    {
        private KeyedSubject<T>? _subject = subject;

        public void Dispose() => Interlocked.Exchange(ref _subject, null)?.TryRemove(key, observer);
    }
}
