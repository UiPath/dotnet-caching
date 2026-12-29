namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a script checks once: the id of the mark, and the token its caller wrote in a field of the mark right before.</summary>
internal sealed record MarkReceipt(string Id, string Field, string Token);
