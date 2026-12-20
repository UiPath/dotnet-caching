namespace UiPath.Caching.Migration.Tests.KeyMove;

// The conditional writes of the key move hash client: where the cache is not moving they are the plain path's; while its keys move they answer that the condition did not hold and write nothing.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashConditionalTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Where_writes_are_plain_a_conditional_write_goes_to_the_plain_client()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S0");

        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Plain.ConditionalSets.Should().Be(1);
        kit.Plain.ConditionalRemoves.Should().Be(1);
    }

    [Theory]
    [InlineData("S1")]
    [InlineData("S3")]
    [InlineData("S5")]
    public async Task While_the_keys_move_a_conditional_write_answers_that_the_condition_did_not_hold_and_writes_nothing(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        await kit.SetAsync(kit.L("k"), original);
        await kit.Kit.SetStateAsync(state, nPop: state == "S1" ? 0 : 1);

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionNotMet.Should().BeTrue();
        removal.ConditionNotMet.Should().BeTrue();
        kit.Plain.ConditionalSets.Should().Be(0);
        kit.Plain.ConditionalRemoves.Should().Be(0);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(original);
    }
}
