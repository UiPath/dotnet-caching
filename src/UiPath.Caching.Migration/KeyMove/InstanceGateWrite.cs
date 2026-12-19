namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The destination state fields, the stored allowed keys the approval was read under and the absolute Redis deadline checked by a gated mutation.</summary>
internal sealed record InstanceGateWrite(long Deadline, HashEntry[]? CloseFields, (string Source, string Destination)? AllowedKeys = null)
{
    internal static HashEntry[] ReadCloseFields(StateRecord state) =>
    [
        new(StateFields.CopiedAt, state.Field(StateFields.CopiedAt)),
        new(StateFields.CanaryAt, state.Field(StateFields.CanaryAt)),
        .. (state.Values ?? new Dictionary<string, string>()).Where(field => field.Key.StartsWith(StateFields.ResiduePrefix, StringComparison.Ordinal))
            .Select(field => new HashEntry(field.Key, field.Value)),
    ];
}
