namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A stored exception consent <c>appr:&lt;kind&gt;</c>, scoped to the current identity.</summary>
internal sealed record Approval(string Kind, string Identity, string Evidence, string Operator, string Confirm)
{
    public static Approval? Of(StateRecord state, string kind) => TryParse(kind, state.Field(StateFields.ApprovalPrefix + kind));

    public static Approval? ValidFor(StateRecord state, string kind) =>
        ApprovalKinds.ConfirmTexts.ContainsKey(kind) && Of(state, kind) is { } approval && (approval.Evidence.Length == 0 || kind == ApprovalKinds.DrainDiscard) && approval.Identity == state.Identity
            ? approval
            : null;

    /// <summary>True when a discard approval of the current identity covers exactly <paramref name="residue"/>; a residue that changed since voids it.</summary>
    public static bool Covers(StateRecord state, SetResidue residue) =>
        !residue.IsEmpty && ValidFor(state, ApprovalKinds.DrainDiscard) is { } approval && approval.Evidence == residue.Digest;

    public static Approval? TryParse(string kind, string text)
    {
        var parts = text.Split('|', 4);
        return parts.Length == 4 ? new Approval(kind, parts[0], parts[1], Uri.UnescapeDataString(parts[2]), Uri.UnescapeDataString(parts[3])) : null;
    }

    public string Encode() => $"{Identity}|{Evidence}|{Uri.EscapeDataString(Operator)}|{Uri.EscapeDataString(Confirm)}";
}
