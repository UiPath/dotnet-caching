namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

internal sealed record ExploreResult(long States, double Schedules, long Terminals, long BlockedTerminals, bool Truncated, Violation? Violation, IReadOnlyList<string> Schedule)
{
    public bool Clean => Violation is null && !Truncated;

    public string Describe() => Violation is null
        ? $"{States} states, {Schedules:0} schedules{(Truncated ? ", TRUNCATED" : string.Empty)}"
        : $"{(Violation.Final ? "final state" : "invariant")} {Violation.Kind} broken: {Violation.Message}\nschedule:\n  " + string.Join("\n  ", Schedule.Select((s, i) => $"{i + 1}. {s}"));
}
