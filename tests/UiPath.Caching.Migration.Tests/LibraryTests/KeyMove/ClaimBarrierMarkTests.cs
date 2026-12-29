using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The cases of the claim barrier with the id of the mark in the place of the replication id, and the cases that only this form has.</summary>
public sealed class ClaimBarrierMarkTests : ClaimBarrierTests
{
    protected override bool Marked => true;

    [Fact]
    public async Task The_reads_stand_around_the_step_and_its_wait()
    {
        var fake = new Fake(Marked);

        (await fake.Store().OpenAsync("rt:a", Fake.Token, "rt", restore: true)).Should().Be(new ClaimResult(1, ClaimDurability.Confirmed));

        fake.Mark.Commands.Should().Equal("CLIENT ID", "INFO server", "HGET mark", "EXEC", "WAIT", "RAISE", "CLIENT ID", "INFO server");
        fake.Mark.RunIds.Should().Equal(Fake.Run);
    }

    [Fact]
    public async Task A_step_before_the_first_mark_is_repeated_once_the_mark_is_there()
    {
        var fake = new Fake(Marked);
        (fake.Mark.Held, fake.Mark.Keeps) = (null, true);

        (await fake.Store().OpenAsync("rt:a", Fake.Token, "rt", restore: true)).Should().Be(new ClaimResult(1, ClaimDurability.Confirmed));

        fake.Steps.Should().Be(2);
    }

    [Fact]
    public async Task A_step_that_another_server_ran_is_repeated()
    {
        var fake = new Fake(Marked) { RanOn = step => step == 0 ? B : A };

        (await fake.Store().OpenAsync("rt:a", Fake.Token, "rt", restore: true)).Should().Be(new ClaimResult(1, ClaimDurability.Confirmed));

        fake.Steps.Should().Be(2);
        fake.Waits.Should().Be(1);
    }

    [Fact]
    public async Task A_step_without_a_wait_asks_for_no_proof()
    {
        var fake = new Fake(Marked);

        (await fake.Store().OpenAsync("rt:a", Fake.Token, "rt", restore: true, confirm: false)).Should().Be(new ClaimResult(1, ClaimDurability.NotRequested));

        fake.Mark.Commands.Should().Equal("EXEC");
    }
}
