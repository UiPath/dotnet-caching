using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class MarkProofTests
{
    [Fact]
    public async Task The_reads_that_close_a_proof_follow_the_raise_when_the_prefix_was_not_known()
    {
        var known = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var primary = new FakeMarkServer(new ManualTimeProvider());
        (await primary.Mark.RaiseAsync(primary.Server, primary.RunId, null, TestContext.Current.CancellationToken)).Should().NotBeNull();
        primary.Commands.Clear();
        primary.PrefixHeld = known.Task;

        var closing = primary.Proof.CloseAsync(primary.Server, new ConnectionProof(primary.ClientId, primary.RunId, primary.Id!), roleDenied: true);
        var before = primary.Commands.ToArray();
        known.SetResult();

        (await closing)!.Value.Proof.Should().Be(new ConnectionProof(primary.ClientId, primary.RunId, primary.Id!));
        before.Should().BeEmpty("a read before the raise proves nothing about it");
        primary.Commands.Should().Equal("RAISE", "CLIENT ID", "INFO server", "INFO replication");
    }
}
