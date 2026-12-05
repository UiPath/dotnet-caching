using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal readonly record struct InstanceWitnessKeys(InstanceKeyRecords Key, CheckpointKeys Checkpoints);
