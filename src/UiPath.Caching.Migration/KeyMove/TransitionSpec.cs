namespace UiPath.Caching.Migration.KeyMove;

internal sealed record TransitionSpec(
    string Code,
    string State,
    string Direction,
    int NPop,
    bool NewMoveId = false,
    bool WayBack = false,
    bool TakeClaim = false,
    bool ReleaseClaim = false,
    PreStep Pre = PreStep.None,
    bool RecheckViews = false,
    BindingChange Binding = BindingChange.None,
    IReadOnlyList<(string Field, string Value)>? PostFields = null,
    IReadOnlyList<string>? PostDelete = null);
