namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The text of a script that checks the mark, and the code of the same write where scripts are refused: WATCH cannot use a receipt, so nothing is sent.</summary>
internal sealed record MarkedScript(string Script, long WithoutScripts);
