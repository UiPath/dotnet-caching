namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The answer of a read of two copies that cover each other, and what a miss saw; a null value means that a side did not answer.</summary>
internal readonly record struct WitnessRead(RedisValue? Value, FillEvidence? Evidence);
