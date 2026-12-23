namespace UiPath.Caching.Migration.KeyMove;

/// <summary>An unused initial enrollment and the newer source record it is in conflict with, as the source's key move is read for them, whether such a read has already been made for that record's identity, and the generation of the conflict it was taken in.</summary>
internal readonly record struct PriorStateDiagnosis(ControlSample Sample, StateRecord State, bool Attempted, long Generation);
