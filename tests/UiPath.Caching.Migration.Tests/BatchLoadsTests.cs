namespace UiPath.Caching.Migration.Tests;

public sealed class BatchLoadsTests
{
    [Fact]
    public void A_change_that_says_nothing_of_the_value_is_told_to_no_load()
    {
        var loads = new BatchLoads();
        var load = new Load();
        loads.Open(load);

        loads.Hear("k", PeerChangeKinds.None);
        loads.Hear(null, PeerChangeKinds.None);
        loads.Hear("k", PeerChangeKinds.Write);

        load.Heard.Should().Equal(("k", PeerChangeKinds.Write));
    }

    private sealed class Load : IBatchLoad
    {
        public List<(string? Key, PeerChangeKinds Change)> Heard { get; } = [];

        public void Hear(string? key, PeerChangeKinds change) => Heard.Add((key, change));
    }
}
