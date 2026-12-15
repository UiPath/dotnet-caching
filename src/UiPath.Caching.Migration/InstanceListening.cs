using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The instance whose invalidations the caches of one instance move group take on this node; both until its first acknowledgement.</summary>
internal sealed class InstanceListening
{
    private const int Both = 0;

    private readonly Lock _gate = new();
    private readonly List<Action> _clears = [];
    private int _side = Both;

    /// <summary>Whether the caches take an event that came from <paramref name="side"/>.</summary>
    public bool Takes(RecordSide side)
    {
        var current = Volatile.Read(ref _side);
        return current == Both || current == Code(side);
    }

    /// <summary>Adds a cache's clear of its local tier; disposing the result removes it.</summary>
    public IDisposable Register(Action clearLocal)
    {
        lock (_gate)
        {
            _clears.Add(clearLocal);
        }

        return new Registration(this, clearLocal);
    }

    /// <summary>For <see cref="KeyMoveSetup.BeforeAck"/>: takes the side of the identity about to be acknowledged; always lets the acknowledgement go.</summary>
    public bool BeforeAck(ActedState acting)
    {
        var target = Code(InstanceBroadcastPlan.Listens(acting));
        Action[] clears;
        lock (_gate)
        {
            if (_side == target)
            {
                return true;
            }

            // The side moves first, so no event of the side left behind lands after the clear.
            Volatile.Write(ref _side, target);
            clears = [.. _clears];
        }

        foreach (var clear in clears)
        {
            clear();
        }

        return true;
    }

    private static int Code(RecordSide side) => side == RecordSide.Src ? 1 : 2;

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
