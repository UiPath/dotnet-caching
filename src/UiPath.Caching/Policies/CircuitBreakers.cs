using System.Collections.Concurrent;

namespace UiPath.Caching.Policies;

/// <summary>The circuit breakers of one pipeline: one for each result type and default value, up to <see cref="DefaultsPerType"/> defaults of a type.</summary>
internal sealed class CircuitBreakers(Func<CircuitBreaker> create)
{
    /// <summary>The defaults of one result type that get a breaker each. A caller that passes a new instance on every call would otherwise add one per call, none of which ever sees enough calls to open.</summary>
    internal const int DefaultsPerType = 32;

    private readonly ConcurrentDictionary<Type, object> _byType = new();

    public CircuitBreaker Get<TResult>(TResult defaultValue) =>
        ((ByDefault<TResult>)_byType.GetOrAdd(typeof(TResult), static (_, create) => new ByDefault<TResult>(create), create)).Get(defaultValue);

    private sealed class ByDefault<TResult>(Func<CircuitBreaker> create)
    {
        private readonly ConcurrentDictionary<Default, CircuitBreaker> _breakers = new();
        private readonly Lock _gate = new();

        // Most result types are read with one default, found here without the map.
        private Entry? _last;
        private CircuitBreaker? _shared;
        private int _count;

        public CircuitBreaker Get(TResult defaultValue)
        {
            var last = Volatile.Read(ref _last);
            if (last is not null && EqualityComparer<TResult>.Default.Equals(last.Default, defaultValue))
            {
                return last.Breaker;
            }

            var key = new Default(defaultValue);
            if (!_breakers.TryGetValue(key, out var breaker))
            {
                breaker = Volatile.Read(ref _count) < DefaultsPerType ? Add(key) : AddedOrShared(key);
            }

            if (last is null)
            {
                Volatile.Write(ref _last, new Entry(defaultValue, breaker));
            }

            return breaker;
        }

        private CircuitBreaker Add(Default key)
        {
            var created = create();
            lock (_gate)
            {
                if (_count < DefaultsPerType && _breakers.TryAdd(key, created))
                {
                    Volatile.Write(ref _count, _count + 1);
                    return created;
                }
            }

            return AddedOrShared(key);
        }

        // The count rises after a breaker is added, so a call that finds no place left finds the breaker that another call has just added for its default.
        private CircuitBreaker AddedOrShared(Default key) => _breakers.TryGetValue(key, out var added) ? added : Shared();

        // The defaults past the limit share one breaker, so their calls still add up to a circuit.
        private CircuitBreaker Shared()
        {
            if (Volatile.Read(ref _shared) is { } shared)
            {
                return shared;
            }

            var created = create();
            return Interlocked.CompareExchange(ref _shared, created, null) ?? created;
        }

        // Wrapped so a null default can still key the map.
        private readonly record struct Default(TResult Value);

        private sealed class Entry(TResult defaultValue, CircuitBreaker breaker)
        {
            public TResult Default => defaultValue;

            public CircuitBreaker Breaker => breaker;
        }
    }
}
