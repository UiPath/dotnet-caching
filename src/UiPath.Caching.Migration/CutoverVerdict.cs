namespace UiPath.Caching.Migration;

internal readonly record struct CutoverVerdict(IReadOnlySet<string> Satisfied, string? Blocker, IReadOnlyList<string> Required);
