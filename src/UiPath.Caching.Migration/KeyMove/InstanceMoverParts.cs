namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the leader's mover of an instance group runs on: the witness on the host's effect connections, and both instances as the mover sees them.</summary>
internal sealed record InstanceMoverParts(InstanceWitness Witness, InstanceMoverSides Sides, ConnectionChanges EffectChanges);
