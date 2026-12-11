namespace UiPath.Caching.Migration.Tests.KeyMove;

internal sealed record InterleavingScenario(string Name, string State, bool NoOrigin, string? InitialL, string? InitialN, Func<InterleavingContext, Func<Task>[]> Actors, int MaxRuns = 400, bool Random = false);
