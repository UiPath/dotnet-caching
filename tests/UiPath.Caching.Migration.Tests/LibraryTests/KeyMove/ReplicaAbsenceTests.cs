using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ReplicaAbsenceTests
{
    private static readonly TimeSpan Pause = TimeSpan.FromSeconds(10);

    private readonly ManualTimeProvider _clock = new();
    private readonly List<double> _told = [];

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

        absence.Answered(_clock.GetTimestamp());

        absence.Counting.Should().BeTrue();
        await FailAsync(absence);
        _told.Should().Equal(10, 20);
    }

    [Fact]
    public async Task A_lease_taken_again_counts_from_zero_and_the_leases_of_two_groups_count_together()
    {
        var absence = Absence();
        LeaseFence[] leases = [new("lease:g1", "a"), new("lease:g2", "b")];
        foreach (var lease in leases.Concat(leases))
        {
            absence.LedUnder(lease);
            await FailAsync(absence);
        }

        absence.LedUnder(leases[0] with { Token = "c" });
        await FailAsync(absence);

        _told.Should().Equal(10, 20, 30, 40, 10);
    }

    [Fact]
    public async Task A_side_that_goes_on_is_not_counted_any_more()
    {
        var absence = new ReplicaAbsence(_clock, (_, _) => Task.FromResult(true));

        (await absence.UnansweredAsync(_clock.GetTimestamp(), TestContext.Current.CancellationToken)).Should().BeTrue();

        absence.Counting.Should().BeFalse();
    }

    [Fact]
    public async Task A_lowering_that_fails_is_tried_again_with_the_next_proof()
    {
        var absence = new ReplicaAbsence(_clock, (_, _) => throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent));

        (await absence.UnansweredAsync(_clock.GetTimestamp(), TestContext.Current.CancellationToken)).Should().BeFalse();

        absence.Counting.Should().BeTrue();
    }

    private ReplicaAbsence Absence() => new(_clock, (unanswered, _) =>
    {
        _told.Add(unanswered.TotalSeconds);
        return Task.FromResult(false);
    });

    // A proof that takes the whole pause.
    private async Task FailAsync(ReplicaAbsence absence)
    {
        var began = _clock.GetTimestamp();
        _clock.Advance(Pause);
        (await absence.UnansweredAsync(began, TestContext.Current.CancellationToken)).Should().BeFalse();
    }
}
