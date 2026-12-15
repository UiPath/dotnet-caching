namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The key mover's rate as an instance mover keeps it: one rate for the process, so the node's caps hold across both movers.</summary>
internal interface IMovePace
{
    /// <summary>Reads the health the rate rises and falls on; its pauses do not hold an instance mover.</summary>
    ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken);

    /// <summary>Charges keys and bytes against the unit's rate and the caps, and returns how long to wait before the next key.</summary>
    TimeSpan Reserve(string unit, int keys, long bytes);

    /// <summary>Marks the start of the work a reservation paid for, so a key held after its reservation gives the next key no slot in the past.</summary>
    void Begin(string unit);

    /// <summary>Records bytes the unit published and has not paid for yet, on the rate, so the debt outlives the mover.</summary>
    void Owe(string unit, long bytes);

    /// <summary>Takes the unit's debt, which the caller pays with its next reservation.</summary>
    long TakeDebt(string unit);

    /// <summary>How long is left of the unit's last reservation at the rates now in force; null when the caller counts the wait down itself.</summary>
    TimeSpan? Remaining(string unit);

    /// <summary>Reports one key the unit has handled; the rate rises only while the unit moves keys.</summary>
    void Observed(string unit, bool moved, TimeSpan elapsed);
}
