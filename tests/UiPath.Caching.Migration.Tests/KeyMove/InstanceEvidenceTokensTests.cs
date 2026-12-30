using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceEvidenceTokensTests
{
    private const string Group = "g1";

    [Fact]
    public void A_group_whose_caches_do_not_read_on_the_destination_advertises_no_receiving_groups()
    {
        var state = new ActedState(KeyMoveStates.Switching, MoverPasses.Forward, 10, "id10", 0, false);
        var tokens = new List<string>();

        new InstanceEvidenceTokens(new InstanceMoveRegistrationEvidence(true, true), [Group], _ => new GroupRules(true, ReadRule.Follow, WriteRule.Follow, state, null, false, true, []), _ => false).AddTo(tokens);

        tokens.Should().Equal(
            InstanceMoveRegistrationEvidence.OldLibraryRemoved,
            InstanceMoveRegistrationEvidence.SlotIndependent,
            InstanceMoveRegistrationEvidence.ReadsBoth(Group, "10:id10"));
    }

    [Fact]
    public void A_group_the_node_read_no_state_of_advertises_only_the_registration_facts()
    {
        var tokens = new List<string>();

        new InstanceEvidenceTokens(new InstanceMoveRegistrationEvidence(true, true), [Group], _ => GroupRules.Unaffected, _ => true).AddTo(tokens);

        tokens.Should().Equal(InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void A_node_that_runs_a_side_without_scripts_says_so_for_that_side(bool src, bool dst)
    {
        var tokens = new List<string>();

        new InstanceEvidenceTokens(new InstanceMoveRegistrationEvidence(true, true), [Group], _ => GroupRules.Unaffected, _ => true, withoutScripts: side => side == RecordSide.Src ? src : dst).AddTo(tokens);

        tokens.Contains("im_ns=src").Should().Be(src);
        tokens.Contains("im_ns=dst").Should().Be(dst);
    }

    [Theory]
    [InlineData(KeyMoveStates.Off, "fwd", false)]
    [InlineData(KeyMoveStates.Preparing, "fwd", true)]
    [InlineData(KeyMoveStates.Switching, "fwd", true)]
    [InlineData(KeyMoveStates.Copying, "fwd", true)]
    [InlineData(KeyMoveStates.Copied, "rev", true)]
    [InlineData(KeyMoveStates.Done, "fwd", false)]
    public void A_node_reads_both_sides_only_while_it_acts_on_a_two_copy_state(string stage, string direction, bool readsBoth) =>
        InstanceEvidenceTokens.ReadsBoth(new ActedState(stage, direction, 10, "id10", 0, false)).Should().Be(readsBoth);

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(false, false, false)]
    [InlineData(true, true, true)]
    public void The_old_library_is_out_when_no_cache_of_the_moved_groups_keeps_a_source(bool withoutSource, bool sourcedCacheOutsideTheMove, bool libraryOnly)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var builder = new RouterBuilder()
            .Add(new RouterCacheRegistration<Item> { Name = "items", Group = Group, Source = withoutSource ? null : new FakeBackend([], clock), WithoutSource = withoutSource, RedisKey = key => key })
            .AddSet(new RouterSetCacheRegistration { Name = "queue", Group = Group, Cache = new RecordingSetCache(), RedisKey = key => "q:" + key });
        if (sourcedCacheOutsideTheMove)
        {
            builder.Add(new RouterCacheRegistration<Item> { Name = "others", Group = "g9", Source = new FakeBackend([], clock), RedisKey = key => key });
        }

        builder.UseInstanceMove(
            new InstanceMoveOptions { Groups = [Group], Source = new PrefixingConnector(null!, "p:"), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), ClockRegressionBound = TimeSpan.Zero },
            moves => moves.UseLibraryKeyPrefix("lib:").AddGroup(Group));

        RouterServiceCollectionExtensions.UsesLibraryOnly(builder).Should().Be(libraryOnly);
    }
}
