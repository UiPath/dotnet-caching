namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What one raise left in the mark: its id, the server time of the raise as stored, and whether the raise made the id.</summary>
internal readonly record struct MarkRaise(string Id, RedisValue RaisedAt, bool Created);
