namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The answer of SPRESENT: its code, and the remaining life in ms of the other side's set after the refresh (-1 none, -2 no set).</summary>
internal readonly record struct DrainPresence(long Code, long RemainingMs);
