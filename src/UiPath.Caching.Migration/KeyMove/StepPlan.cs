namespace UiPath.Caching.Migration.KeyMove;

internal sealed record StepPlan(
    StepKind Kind,
    TransitionSpec? Spec = null,
    IReadOnlyList<StageAlert>? Alerts = null,
    string? AutoHoldSet = null,
    bool AutoHoldClear = false,
    IReadOnlyList<(string Field, string Value)>? Fields = null,
    bool AllAck = false,
    string? Caches = null,
    IReadOnlyList<string>? OverriddenGates = null,
    (string Side, SetResidue Residue)? Discard = null)
{
    public static StepPlan Nothing { get; } = new(StepKind.None);

    public IReadOnlyList<StageAlert> AlertList => Alerts ?? [];

    public IReadOnlyList<(string Field, string Value)> FieldList => Fields ?? [];

    public static StepPlan Wait(string code, string detail) => new(StepKind.None, Alerts: [new StageAlert(code, detail)]);

    public StepPlan WithOverrides(string detail, IReadOnlyList<string> gates) =>
        this with { Alerts = [.. AlertList, new StageAlert("gate_override", detail)], OverriddenGates = gates };
}
