namespace UiPath.Caching.Migration.Tests.KeyMove.Harness;

internal sealed record InterleavingRun(IReadOnlyList<(int Chosen, int Options)> Trace, IReadOnlyList<string> Violations);
