namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The approved modes of a start as its state record held them; the swap stops once that id committed or the text changed.</summary>
internal readonly record struct ReplicaModeApproval(string StateId, string Modes);
