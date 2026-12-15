using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class InstanceGroupKeyNamesTests
{
    [Theory]
    [InlineData("lib:mg:{grp}:state", "grp")]
    [InlineData("lib:mg:{a.b_c:d>e@f+g-h}:state", "a.b_c:d>e@f+g-h")]
    [InlineData("lib:mg:{grp}:lead", null)]
    [InlineData("lib:mg:{}:state", null)]
    [InlineData("lib:mg:grp:state", null)]
    [InlineData("other:mg:{grp}:state", null)]
    public void The_state_group_is_read_from_a_state_key(string key, string? group) =>
        InstanceKeyRegistration.StateGroup("lib:", key).Should().Be(group);

    [Theory]
    [InlineData("lib:mg:{grp}:lead", "grp")]
    [InlineData("lib:mg:{grp}:state", null)]
    [InlineData("lib:mg:{}:lead", null)]
    [InlineData("other:mg:{grp}:lead", null)]
    public void The_leader_group_is_read_from_a_leader_key(string key, string? group) =>
        InstanceKeyRegistration.LeaderGroup("lib:", key).Should().Be(group);

    [Theory]
    [InlineData("lib:mg:{bad group}:state", true)]
    [InlineData("lib:mg:{bad group}:lead", false)]
    public void An_invalid_group_name_is_refused_rather_than_read(string key, bool state)
    {
        var read = () => state ? InstanceKeyRegistration.StateGroup("lib:", key) : InstanceKeyRegistration.LeaderGroup("lib:", key);

        read.Should().Throw<FormatException>();
    }

    [Theory]
    [InlineData("lib:mg:{x}:ctl:grp", "grp")]
    [InlineData("lib:mg:{x}:ctl:bad group", null)]
    [InlineData("lib:mg:{x}:state", null)]
    public void The_slot_control_group_is_read_from_a_slot_control_key(string key, string? group) =>
        InstanceKeyRegistration.SlotControlGroup("lib:", key).Should().Be(group);
}
