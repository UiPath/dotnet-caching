namespace UiPath.Caching.Migration;

/// <summary>Per-key state of one cache on one node: a lock that serializes writes to the key, and a generation that every settled mutation, peer eviction and final pending eviction advances. An entry lives only while a mutation or a load holds it.</summary>
internal sealed class KeyGates
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, KeyState> _states = [with(StringComparer.Ordinal)];
    private KeyState? _spare;

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _states.Count;
            }
        }
    }

    public KeyState Acquire(string key)
    {
        lock (_gate)
        {
            if (!_states.TryGetValue(key, out var state))
            {
                state = _spare ?? new KeyState();
                _spare = null;
                _states[key] = state;
            }

            state.Users++;
            return state;
        }
    }

    public void Release(string key, KeyState state)
    {
        lock (_gate)
        {
            if (--state.Users == 0)
            {
                _states.Remove(key);
                if (_spare is null)
                {
                    // The last user released both its reference and the semaphore.
                    _spare = state;
                }
                else
                {
                    state.Dispose();
                }
            }
        }
    }

    /// <summary>Advances the generation of a key someone is holding; nobody holding it has no generation to protect.</summary>
    public void Advance(string key)
    {
        lock (_gate)
        {
            if (_states.TryGetValue(key, out var state))
            {
                state.Advance();
            }
        }
    }

    /// <summary>What a peer did to the key; told after <see cref="Advance"/>, so a store that passed its check before either finds the change once it returns.</summary>
    public void Hear(string key, PeerChangeKinds change)
    {
        lock (_gate)
        {
            if (_states.TryGetValue(key, out var state))
            {
                state.Hear(change);
            }
        }
    }
}
