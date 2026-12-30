namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One admitted unit of work of a group: counted under the identity it was admitted under, until it completes or is re-admitted under a newer one.</summary>
internal sealed class AdmittedUnit : IDisposable
{
    private readonly EpochGate _gate;
    private readonly string _group;
    private readonly bool _promotion;
    private int _done;

    internal AdmittedUnit(EpochGate gate, string group, long ep, string id, bool promotion)
    {
        (_gate, _group, Ep, Id, _promotion) = (gate, group, ep, id, promotion);
    }

    public long Ep { get; private set; }

    public string Id { get; private set; }

    /// <summary>The identity in the control record when another one has replaced <see cref="Id"/> there; null otherwise.</summary>
    public string? RecordId { get; set; }

    /// <summary>True after a <see cref="Readmit"/> that found no newer identity in the gate.</summary>
    public bool Refused { get; private set; }

    /// <summary>Counts the unit under the identity now in force, after a script returned -1; false when the identity did not change, so the unit is not re-run.</summary>
    public bool Readmit()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _done) == 1, this);

        var moved = _gate.Move(this, _group, _promotion);
        Refused = !moved;
        return moved;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _done, 1) == 0)
        {
            _gate.Leave(_group, Ep, Id, _promotion);
        }
    }

    internal void Rebind(long ep, string id) => (Ep, Id) = (ep, id);
}
