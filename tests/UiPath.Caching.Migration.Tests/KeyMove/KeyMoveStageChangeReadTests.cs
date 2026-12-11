using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Reads of a node whose rules are behind a stage change: the move committed a new identity in the key's control records, and the node has not read it.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveStageChangeReadTests(RedisFixture fixture)
{
    private const string Key = "k";
    private const string Next = "next";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_miss_of_a_cache_with_no_source_whose_records_moved_into_copying_reads_the_state_once_and_answers(string from)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true);
        await kit.PrepareAsync(Key);
        await kit.SetStateAsync(from, nPop: 0);
        var ep = kit.Ep + 1;
        await kit.AdvanceRecordsAsync(Key, ep, Next);
        await kit.Db.StringSetAsync(kit.N(Key), "moved");
        kit.Plane.CatchingUp = () =>
        {
            kit.Learn(ep, Next, KeyMoveStates.Copying);
            return Task.CompletedTask;
        };

        var read = await kit.Client.ReadAsync(Key, Ct);

        read.Value!.Name.Should().Be("moved");
        kit.Plane.CatchUps.Should().Be(1);
        kit.Plane.Reuse.Should().Be(new KeyMoveOptions().AdmissionPoll, "a state read younger than the admission poll is reused");
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Switching)]
    public async Task A_hash_miss_of_a_cache_with_no_source_whose_records_moved_into_copying_reads_the_state_once_and_answers(string from)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync(Key);
        await kit.Kit.SetStateAsync(from, nPop: 0);
        var ep = kit.Kit.Ep + 1;
        await kit.Kit.AdvanceRecordsAsync(Key, ep, Next);
        kit.Kit.Plane.CatchingUp = () =>
        {
            kit.Kit.Learn(ep, Next, KeyMoveStates.Copying);
            return Task.CompletedTask;
        };

        var read = await kit.Client.ReadAsync(Key, null, Ct);

        read.Kind.Should().Be(ReadOutcome.Absent);
        kit.Kit.Plane.CatchUps.Should().Be(1);
        kit.Kit.Plane.Reuse.Should().Be(new KeyMoveOptions().AdmissionPoll, "a state read younger than the admission poll is reused");
    }

    [Fact]
    public async Task A_miss_whose_node_learns_the_next_state_during_the_read_takes_its_plan_without_reading_the_state()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true);
        await kit.PrepareAsync(Key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var ep = kit.Ep + 1;
        await kit.AdvanceRecordsAsync(Key, ep, Next);
        await kit.Db.StringSetAsync(kit.N(Key), "moved");
        kit.Schedule.Hook = LearnsAtControlCheck(kit, ep);

        var read = await kit.Client.ReadAsync(Key, Ct);

        read.Value!.Name.Should().Be("moved");
        kit.Plane.CatchUps.Should().Be(0);
    }

    [Fact]
    public async Task A_hash_miss_whose_node_learns_the_next_state_during_the_read_takes_its_plan_without_reading_the_state()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync(Key);
        await kit.Kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        var ep = kit.Kit.Ep + 1;
        await kit.Kit.AdvanceRecordsAsync(Key, ep, Next);
        kit.Kit.Schedule.Hook = LearnsAtControlCheck(kit.Kit, ep);

        var read = await kit.Client.ReadAsync(Key, null, Ct);

        read.Kind.Should().Be(ReadOutcome.Absent);
        kit.Kit.Plane.CatchUps.Should().Be(0);
    }

    [Fact]
    public async Task A_miss_whose_records_stay_ahead_of_the_state_read_reads_the_state_only_once()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true);
        await kit.PrepareAsync(Key);
        await kit.SetStateAsync(KeyMoveStates.Preparing, nPop: 0);
        await kit.AdvanceRecordsAsync(Key, kit.Ep + 1, Next);

        var read = await kit.Client.ReadAsync(Key, Ct);

        read.Kind.Should().Be(ReadOutcome.Unavailable);
        kit.Plane.CatchUps.Should().Be(1);
    }

    // The ack tick of the node reads the next state while the read compares the key's control record.
    private static Func<SchedulePointStep, int, Task> LearnsAtControlCheck(KeyMoveKit kit, long ep) => (step, _) =>
    {
        if (step == SchedulePointStep.ControlCheck)
        {
            kit.Learn(ep, Next, KeyMoveStates.Copying);
        }

        return Task.CompletedTask;
    };
}
