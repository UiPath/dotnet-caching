namespace UiPath.Caching.KeyMove;

/// <summary>A stored exception consent <c>appr:&lt;kind&gt;</c>, scoped to the current identity.</summary>
internal sealed record Approval(string Kind, string Identity, string Evidence, string Operator, string Confirm)
{
    public static Approval? Of(StateRecord state, string kind) => TryParse(kind, state.Field(StateFields.ApprovalPrefix + kind));

    public static Approval? ValidFor(StateRecord state, string kind) =>
        ApprovalKinds.ConfirmTexts.ContainsKey(kind) && Of(state, kind) is { Evidence.Length: 0 } approval && approval.Identity == state.Identity
            ? approval
            : null;

    public static Approval? TryParse(string kind, string text)
    {
        var parts = text.Split('|', 4);
        return parts.Length == 4 ? new Approval(kind, parts[0], parts[1], Uri.UnescapeDataString(parts[2]), Uri.UnescapeDataString(parts[3])) : null;
    }

    public string Encode() => $"{Identity}|{Evidence}|{Uri.EscapeDataString(Operator)}|{Uri.EscapeDataString(Confirm)}";
}
