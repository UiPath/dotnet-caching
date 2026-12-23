using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The instances whose invalidations the caches of one instance move group take on this node; both until its first acknowledgement.</summary>
internal sealed class InstanceListening
{
    private readonly Lock _gate = new();
    private readonly List<Action> _clears = [];
    private int _sides = (int)ListenSides.Both;

    /// <summary>Whether the caches take an event that came from <paramref name="side"/>.</summary>
    public bool Takes(RecordSide side) => InstanceBroadcastPlan.Takes((ListenSides)Volatile.Read(ref _sides), side);

    /// <summary>Adds a cache's clear of its local tier; disposing the result removes it.</summary>
    public IDisposable Register(Action clearLocal)
    {
        lock (_gate)
        {
            _clears.Add(clearLocal);
        }

        return new Registration(this, clearLocal);
    }

    /// <summary>For <see cref="KeyMoveSetup.BeforeAck"/>: takes the sides of the identity about to be acknowledged, and clears the local tier when a side is left; always lets the acknowledgement go.</summary>
    public bool BeforeAck(ActedState acting)
    {
        var target = (int)InstanceBroadcastPlan.Listens(acting);
        Action[] clears;
        lock (_gate)
        {
            var left = _sides & ~target;
            if (_sides == target)
            {
                return true;
            }

            // The sides move first, so no event of a side left behind lands after the clear; taking one more side loses no event and clears nothing.
            Volatile.Write(ref _sides, target);
            if (left == 0)
            {
                return true;
            }

            clears = [.. _clears];
        }

        foreach (var clear in clears)
        {
            clear();
        }

        return true;
    }

    private void Remove(Action clearLocal)
    {
        lock (_gate)
        {
            _clears.Remove(clearLocal);
        }
    }

    private sealed class Registration(InstanceListening owner, Action clearLocal) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                owner.Remove(clearLocal);
            }
        }
    }
}
