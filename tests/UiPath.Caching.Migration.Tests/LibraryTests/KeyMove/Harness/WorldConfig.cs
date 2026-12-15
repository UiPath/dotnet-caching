using System.Collections.Immutable;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

internal sealed record WorldConfig(ImmutableArray<KeySpec> Keys, ModelFaults Faults)
{
    public long FenceTtl { get; init; } = 100;

    public long MaxCapture { get; init; } = 2;

    public bool SplitCapReply { get; init; }

    public int Nodes { get; init; } = 2;

    public IEnumerable<string> Cids => Keys.Select(k => k.Cid).Distinct();
}
