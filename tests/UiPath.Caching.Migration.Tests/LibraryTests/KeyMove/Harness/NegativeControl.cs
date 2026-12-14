namespace UiPath.Caching.Tests.KeyMove.Harness;

internal sealed record NegativeControl(string Name, ModelFaults Faults, Func<ModelFaults, World> Build, string Kind);
