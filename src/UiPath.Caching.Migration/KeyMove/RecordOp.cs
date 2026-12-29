namespace UiPath.Caching.Migration.KeyMove;

// The condition plan and read-back predicate are used on servers that refuse scripts.
internal sealed record RecordOp(
    RedisKey Key,
    ScriptCall Call,
    Func<HashEntry[], ConditionPlan> Plan,
    Func<HashEntry[], bool> Applied,
    LeaseFence? Fence = null,
    ControlRecord? AdmittedControl = null,
    long Deadline = 0)
{
    /// <summary>What a script proves its generation with, on a side that has a mark; null when the script asks the server.</summary>
    public MarkGuard? Guard { get; private init; }

    public RecordOp Under(MarkGuard? guard)
    {
        if (guard is null)
        {
            return this;
        }

        var refused = new ConditionPlan(Call.MarkedForm.WithoutScripts, [], null);
        return this with { Guard = guard, Plan = _ => refused };
    }
}
