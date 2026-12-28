using System.Collections.Concurrent;
using System.Diagnostics;

namespace UiPath.Caching.Broadcast;

internal sealed partial class KeyedSubject<T> : IEventSubject<T> where T : IEvent
{
    // Room on the stack for what the first observers return, one per cache on the topic; more allocates.
    private const int InlineTellings = 8;

    // Per key, its observer, or its observers as an array replaced whole on every change under the keyed lock: readers take the value as it is. One token per entry is the norm, so one observer is held without an array.
    private readonly ConcurrentDictionary<string, object> _keyedObservers = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<IObserver<T>, byte> _broadcastObservers = new();
    private readonly Lock _keyedLock = new();

    private readonly ILogger _logger;
    private readonly TimeSpan _slowObserverThreshold;
    private volatile bool _completed;
    // Replaced whole under the keyed lock, so a dispatch reads it without allocating.
    private volatile IFirstObserver<T>[] _firstObservers = [];

    public KeyedSubject(ILogger logger, TimeSpan? slowObserverThreshold = null)
    {
        _logger = logger;
        _slowObserverThreshold = slowObserverThreshold ?? TimeSpan.MaxValue;
    }

    public IDisposable Subscribe(IObserver<T> observer)
    {
        if (_completed)
        {
            observer.OnCompleted();
            return Disposable.Empty;
        }

        // Completion may run while this registers: checked again after, and whoever removes the observer completes it, once.
        if (observer is IKeyedObserver<T> keyed)
        {
            lock (_keyedLock)
            {
                _keyedObservers.AddOrUpdate(
                    keyed.Key,
                    static (_, added) => added,
                    static (_, current, added) => Append(current, added),
                    observer);
            }

            return CompletedMeanwhile(keyed.Key, observer) ? Disposable.Empty : new Subscription(this, keyed.Key, observer);
        }

        if (observer is IFirstObserver<T> first)
        {
            lock (_keyedLock)
            {
                if (Array.IndexOf(_firstObservers, first) < 0)
                {
                    _firstObservers = [.. _firstObservers, first];
                }
            }
        }
        else
        {
            _broadcastObservers.TryAdd(observer, 0);
        }

        return CompletedMeanwhile(null, observer) ? Disposable.Empty : new Subscription(this, null, observer);
    }

    public void OnNext(T value)
    {
        if (_completed)
        {
            return;
        }

        if (value.Type == KnownEventTypes.TopicInvalidated)
        {
            Invalidate(MissedEventsReason.Lost);
            return;
        }

        // Taken once, so the observers told after the others are those told before them.
        var firsts = _firstObservers;
        Span<long> tellings = firsts.Length <= InlineTellings ? stackalloc long[InlineTellings] : new long[firsts.Length];
        for (var i = 0; i < firsts.Length; i++)
        {
            tellings[i] = SafeTelling(firsts[i], value);
        }

        try
        {
            // Looked up after the first observers: a token that subscribes before they return is told.
            var key = value.Key;
            if (key != null && _keyedObservers.TryGetValue(key, out var observers))
            {
                foreach (var observer in new Observers(observers))
                {
                    SafeOnNext(observer, value);
                }
            }

            foreach (var kvp in _broadcastObservers)
            {
                SafeOnNext(kvp.Key, value);
            }
        }
        finally
        {
            for (var i = 0; i < firsts.Length; i++)
            {
                SafeTold(firsts[i], value, tellings[i]);
            }
        }
    }

    public void OnCompleted()
    {
        _completed = true;

        // Taken and cleared in one step under the keyed lock, so the observers taken are this call's to complete. One registered before is taken here; one registered after sees the flag and completes itself.
        KeyValuePair<string, object>[] keyed;
        lock (_keyedLock)
        {
            keyed = _keyedObservers.ToArray();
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

        foreach (var kvp in _broadcastObservers)
        {
            CompleteIfRemoved(null, kvp.Key);
        }
    }

    public void Dispose() => OnCompleted();

    /// <summary>Expires every <see cref="IMissedEventsObserver"/> observer and keeps it subscribed.</summary>
    public void Invalidate(MissedEventsReason reason)
    {
        if (_completed)
        {
            return;
        }

        var firsts = _firstObservers;
        foreach (var first in firsts)
        {
            SafeLosing(first, reason);
        }

        try
        {
            foreach (var observers in _keyedObservers.Values)
            {
                foreach (var observer in new Observers(observers))
                {
                    SafeInvalidate(observer, reason);
                }
            }

            foreach (var kvp in _broadcastObservers)
            {
                SafeInvalidate(kvp.Key, reason);
            }
        }
        finally
        {
            foreach (var first in firsts)
            {
                SafeLost(first);
            }
        }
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
        var start = Stopwatch.GetTimestamp();
        try
        {
            observer.OnNext(value);
        }
        catch (Exception ex)
        {
            LogObserverOnNextFailed(ex, value.Id);
        }

        LogIfSlow(observer, start, value);
    }

    private void LogIfSlow(IObserver<T> observer, long start, T value)
    {
        var elapsed = Stopwatch.GetElapsedTime(start);
        if (elapsed > _slowObserverThreshold)
        {
            LogObserverSlow(observer.GetType().FullName, elapsed.TotalMilliseconds, value.Id);
        }
    }

    private long SafeTelling(IFirstObserver<T> first, T value)
    {
        var telling = IFirstObserver<T>.Unknown;
        var start = Stopwatch.GetTimestamp();
        try
        {
            telling = first.Telling(value);
        }
        catch (Exception ex)
        {
            LogObserverOnNextFailed(ex, value.Id);
        }

        LogIfSlow(first, start, value);
        return telling;
    }

    private void SafeTold(IFirstObserver<T> first, T value, long telling)
    {
        try
        {
            first.Told(value, telling);
        }
        catch (Exception ex)
        {
            LogObserverOnNextFailed(ex, value.Id);
        }
    }

    private void SafeLosing(IFirstObserver<T> first, MissedEventsReason reason)
    {
        try
        {
            first.Losing(reason);
        }
        catch (Exception ex)
        {
            LogObserverInvalidateFailed(ex);
        }
    }

    private void SafeLost(IFirstObserver<T> first)
    {
        try
        {
            first.Lost();
        }
        catch (Exception ex)
        {
            LogObserverInvalidateFailed(ex);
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
            return observer is IFirstObserver<T> first ? TryRemoveFirst(first) : _broadcastObservers.TryRemove(observer, out _);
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

    private bool TryRemoveFirst(IFirstObserver<T> observer)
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

        public void Dispose()
        {
            Interlocked.Exchange(ref _subject, null)?.TryRemove(key, observer);
        }
    }
}
