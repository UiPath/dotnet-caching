namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The owned keys in a repair scope and whether the scan exhausted that scope.</summary>
internal sealed record WitnessRepairInventory(IReadOnlyList<string> Keys, bool Complete);
