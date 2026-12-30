using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The cases of the barrier with the id of the mark in the place of the replication id, and the cases that only this form has.</summary>
public sealed class ServerBarrierMarkTests : ServerBarrierTests
{
    protected override bool Marked => true;

    [Fact]
    public async Task The_reads_stand_around_the_write_and_its_wait_and_none_is_in_the_transaction()
    {
        var fake = new Fake(Marked);

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);

        fake.Mark.Commands.Should().Equal("CLIENT ID", "INFO server", "HGET mark", "EXEC", "WAIT", "RAISE", "CLIENT ID", "INFO server");
        fake.Mark.RunIds.Should().Equal(Fake.Run);
        fake.Mark.BoundIds.Should().Equal([FakeMark.IdOf(Fake.Repl)], "a proof must not replace the mark that another primary made since its write");
        fake.Roles.Should().Be(2);
    }

    // Writes of the move can wait for this one, so what closes its proof takes one round trip.
    [Fact]
    public async Task Everything_that_closes_the_proof_is_sent_behind_the_raise_without_its_reply()
    {
        var raised = new TaskCompletionSource();
        var fake = new Fake(Marked);
        fake.Mark.RaiseHeld = raised.Task;

        var write = fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false);

        write.IsCompleted.Should().BeFalse();
        fake.Mark.Commands.Should().EndWith(["RAISE", "CLIENT ID", "INFO server"]);
        fake.Roles.Should().Be(2, "the role is the last answer of the proof");
        raised.SetResult();
        (await write).Should().Be(BarrierOutcome.Confirmed);
    }

    [Fact]
    public async Task The_confirmed_proof_names_the_connection_the_process_and_the_mark()
    {
        var fake = new Fake(Marked);
        var barrier = fake.Barrier();

        await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false);

        barrier.LastProof.Should().Be(new ConnectionProof(7, Fake.Run, FakeMark.IdOf(Fake.Repl)));
    }

    [Fact]
    public async Task A_write_whose_connection_is_replaced_before_the_wait_is_never_confirmed()
    {
        // The WAIT of the new connection answers 1, as it has nothing to wait for.
        var fake = new Fake(Marked) { PostClientId = _ => 8 };
        var barrier = fake.Barrier(retries: 1);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        fake.Waits.Should().Be(2);
        barrier.LastProof.Should().BeNull();
    }

    [Fact]
    public async Task A_write_before_the_first_mark_is_repeated_once_the_mark_is_there()
    {
        var fake = new Fake(Marked);
        (fake.Mark.Held, fake.Mark.Keeps) = (null, true);

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);

        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1, "the first write had nothing that a later read could be compared with");
    }

    [Fact]
    public async Task A_mark_on_another_primary_proves_nothing_and_is_not_raised()
    {
        var fake = new Fake(Marked) { MarkOwner = () => B };

        (await fake.Barrier(retries: 1).WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        fake.Mark.Raises.Should().Be(0);
    }

    [Fact]
    public async Task A_transaction_that_another_server_ran_is_repeated()
    {
        var fake = new Fake(Marked) { RanOn = write => write == 0 ? B : A };

        (await fake.Barrier().WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.Confirmed);

        fake.Writes.Should().Be(2);
        fake.Waits.Should().Be(1);
    }

    [Theory]
    [InlineData("NOPERM this user has no permissions to run the 'eval' command")]
    [InlineData("BUSY Redis is busy running a script.")]
    public async Task A_raise_that_does_not_answer_leaves_the_write_unproven_and_a_wait_of_zero_unknown(string error)
    {
        var fake = new Fake(Marked) { RaiseError = _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, error), Wait = call => Task.FromResult(call == 0 ? 1L : 0L) };
        var barrier = fake.Barrier(retries: 1);

        (await barrier.WriteAndWaitAsync(Fake.Write, wayBack: false)).Should().Be(BarrierOutcome.NotConfirmed);

        fake.Waits.Should().Be(2);
        barrier.LastWaitFailed.Should().BeFalse();
        barrier.FailedWaitProof.Should().BeNull();
    }

    [Fact]
    public async Task A_wait_of_zero_counts_as_a_failure_only_with_the_proof_of_the_same_connection_process_and_mark()
    {
        var bound = new Fake(Marked) { Wait = _ => Task.FromResult(0L) };
        var changed = new Fake(Marked) { Wait = _ => Task.FromResult(0L), PostReplicationId = _ => "repl-other" };
        var (first, second) = (bound.Barrier(retries: 0), changed.Barrier(retries: 0));

        await first.WriteAndWaitAsync(Fake.Write, wayBack: false);
        await second.WriteAndWaitAsync(Fake.Write, wayBack: false);

        first.FailedWaitProof.Should().Be(new ConnectionProof(7, Fake.Run, FakeMark.IdOf(Fake.Repl)));
        second.LastWaitFailed.Should().BeFalse();
        second.FailedWaitProof.Should().BeNull();
    }

    [Fact]
    public async Task A_write_that_has_to_watch_is_refused_before_a_connection_is_opened()
    {
        var fake = new Fake(Marked);
        var barrier = fake.Barrier();
        static Task<RecoveryWatchConnection> Open(EndPoint endpoint, CancellationToken cancellationToken) => throw new InvalidOperationException("No watch connection is needed.");

        var controls = await barrier.WriteAdmittedControlsAsync([], string.Empty, Open, CancellationToken.None);
        var publication = await barrier.WriteBoundPublicationAsync(null!, Open, CancellationToken.None);

        controls.Code.Should().Be(MoveScripts.ControlGenerationChanged);
        controls.Confirmed.Should().BeFalse();
        publication.Code.Should().Be(MoveScripts.DurableOwnerChanged);
        publication.Confirmed.Should().BeFalse();
        fake.Mark.Commands.Should().BeEmpty();
    }
}
