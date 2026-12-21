namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The text of <see cref="KeyMoveGateIds.InstanceStateBeforeKeyMove"/>: what is stale and which records an operator removes.</summary>
internal static class InstanceStateBeforeKeyMoveAdvice
{
    private static readonly string[] RecordLabels = ["destination state", "destination control record", "destination enrollment record", "source enrollment record"];

    public static string Describe(string group, StateRecord stale, long keyMoveEp, string keyMoveId, IReadOnlyList<string> records)
    {
        var text = $"Group {group}: the destination holds an instance state (ep {stale.Ep}, id {stale.Id}) from an enable made before the key move (ep {keyMoveEp}, id {keyMoveId}), so writes stay closed.";
        return records.Count == 0
            ? $"{text} With the group in key mode, remove the records of that enrollment, then enable the instance move again."
            : $"{text} With the group in key mode, remove the records of that enrollment, then enable the instance move again: {string.Join("; ", records.Select(Label))}.";
    }

    private static string Label(string record, int index) => index < RecordLabels.Length ? $"{RecordLabels[index]} {record}" : record;
}
