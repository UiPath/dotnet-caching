namespace UiPath.Caching.Migration;

/// <summary>A replica whose INFO the server refuses for good: what names it and quotes the server ("replica r of u: NOPERM ..."), and whether the cause is an ACL, which permission can fix, or a command the server does not run.</summary>
internal sealed record ReplicaRefusal(string Note, bool Acl);
