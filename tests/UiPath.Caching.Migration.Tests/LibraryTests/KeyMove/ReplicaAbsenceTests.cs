using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ReplicaAbsenceTests
{
    private static readonly TimeSpan Pause = TimeSpan.FromSeconds(10);

    private readonly ManualTimeProvider _clock = new();
    private readonly List<double> _told = [];
    private readonly ReplicaAbsenceCount _count;
    private long _term = 1;

    public ReplicaAbsenceTests() => _count = new ReplicaAbsenceCount(_clock, () => _term);

    [Fact]
    public async Task The_time_counts_from_the_start_of_the_first_proof_that_failed()
    {
        var absence = Absence();

        await FailAsync(absence);
        await FailAsync(absence);
        await FailAsync(absence);

        _told.Should().Equal(10, 20, 30);
        absence.Counting.Should().BeTrue();
    }

    [Fact]
    public async Task An_answer_ends_it()
    {
        var absence = Absence();
        await FailAsync(absence);

        absence.Answered();

        absence.Counting.Should().BeFalse();
        await FailAsync(absence);
        _told.Should().Equal(10, 10);
    }

    // On a cluster another primary may have no replica while this one has.
    [Fact]
    public async Task A_write_that_was_confirmed_later_takes_back_only_its_own_count()
    {
        var absence = Absence();
        await FailAsync(absence);

        absence.Answered(new object());

        absence.Counting.Should().BeTrue();
        await FailAsync(absence);
        _told.Should().Equal(10, 20);
    }

    // The replica answered another proof while this one waited.
    [Fact]
    public async Task A_proof_that_began_before_the_last_answer_counts_from_the_answer()
    {
        var absence = Absence();
        var began = absence.Begin();
        _clock.Advance(Pause);
        absence.Answered();
        _clock.Advance(Pause);

        await absence.UnansweredAsync(began, null, TestContext.Current.CancellationToken);

        _told.Should().Equal(10);
    }

    // The token of a lease is the same for the life of its node.
    [Fact]
    public async Task A_lease_taken_again_under_the_same_token_counts_from_zero()
    {
        var absence = Absence();
        await FailAsync(absence);
        await FailAsync(absence);

        _term++;
        absence.Counting.Should().BeFalse();
        await FailAsync(absence);
        await FailAsync(absence);

        _told.Should().Equal(10, 20, 10, 20);
    }

    [Fact]
    public async Task A_proof_that_the_end_of_a_lease_interrupted_begins_no_count_before_it()
    {
        var absence = Absence();
        await FailAsync(absence);
        var began = absence.Begin();
        _term++;
        _clock.Advance(Pause);

        await absence.UnansweredAsync(began, null, TestContext.Current.CancellationToken);

        _told.Should().Equal(10, 0);
    }

    // As after a new connection, over which the node builds its services again.
    [Fact]
    public async Task The_count_goes_on_with_other_services()
    {
        await FailAsync(Absence());

        await FailAsync(Absence());

        _told.Should().Equal(10, 20);
    }

    [Fact]
    public async Task A_side_that_goes_on_is_not_counted_any_more()
    {
        var absence = new ReplicaAbsence(_count, (_, _, _) => Task.FromResult(true));

        (await absence.UnansweredAsync(absence.Begin(), null, TestContext.Current.CancellationToken)).Should().BeTrue();

        absence.Counting.Should().BeFalse();
    }

    [Fact]
    public async Task A_lowering_that_fails_is_tried_again_with_the_next_proof()
    {
        var absence = new ReplicaAbsence(_count, (_, _, _) => throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent));

        (await absence.UnansweredAsync(absence.Begin(), null, TestContext.Current.CancellationToken)).Should().BeFalse();

        absence.Counting.Should().BeTrue();
    }

    private ReplicaAbsence Absence() => new(_count, (unanswered, term, _) =>
    {
        _told.Add(unanswered.TotalSeconds);
        return Task.FromResult(false);
    });

    // A proof that takes the whole pause.
    private async Task FailAsync(ReplicaAbsence absence)
    {
        var began = absence.Begin();
        _clock.Advance(Pause);
        (await absence.UnansweredAsync(began, null, TestContext.Current.CancellationToken)).Should().BeFalse();
    }
}
