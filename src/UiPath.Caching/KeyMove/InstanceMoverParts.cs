namespace UiPath.Caching.KeyMove;

/// <summary>What the leader's mover of an instance group runs on: the witness on the host's effect connections, and both instances as the mover sees them.</summary>
/// <param name="EffectChanges">The changes of the effect connections, which abandon a promotion before its next effect.</param>
internal sealed record InstanceMoverParts(InstanceWitness Witness, InstanceMoverSides Sides, ConnectionChanges EffectChanges);
