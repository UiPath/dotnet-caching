using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The cases of the durability probe with the mark in the place of the replication id, and the case that only this form has.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InstanceDurabilityProbeMarkTests(RedisContainerFixture fixture) : InstanceDurabilityProbeTests(fixture)
{
    protected override bool Marked => true;

    [Fact]
    public async Task A_wait_of_zero_on_a_server_whose_mark_was_replaced_says_nothing_about_its_replicas()
    {
        await using var kit = await KitAsync();
        kit.Topology.BeforeWait = async (_, _) => _ = await kit.ControlDb.KeyDeleteAsync(kit.Names.Mark);
        await using var probe = Probe(kit, wait: 0);

        var reading = await probe.ProbeAsync(TestContext.Current.CancellationToken);

        reading.WaitConfirmed.Should().BeFalse();
        InstanceDurabilityProbe.SaysWaitFails(reading.Reason).Should().BeFalse("the write may be lost, so the answer counts for no server");
    }
}
