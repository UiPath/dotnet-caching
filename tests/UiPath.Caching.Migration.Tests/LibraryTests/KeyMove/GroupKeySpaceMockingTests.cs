using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class GroupKeySpaceMockingTests
{
    // On Castle.Core 5.2.1 an NSubstitute substitute throws on any call to an overridable default member (castleproject/Core#684).
    [Fact]
    public void The_group_key_space_has_no_overridable_default_member()
    {
        var defaults = typeof(IGroupKeySpace).GetInterfaces().Prepend(typeof(IGroupKeySpace))
            .SelectMany(t => t.GetMethods())
            .Where(m => m.IsVirtual && !m.IsAbstract)
            .Select(m => $"{m.DeclaringType!.Name}.{m.Name}")
            .ToArray();

        defaults.Should().BeEmpty();
    }
}
