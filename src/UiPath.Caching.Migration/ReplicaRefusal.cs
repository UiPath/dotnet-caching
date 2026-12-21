namespace UiPath.Caching.Migration;

/// <summary>A replica whose INFO the server refuses for good: what names it and quotes the server ("replica r of u: NOPERM ..."), and what the refusal is, which decides the advice.</summary>
internal sealed record ReplicaRefusal(string Note, ReplicaRefusalKind Kind);
