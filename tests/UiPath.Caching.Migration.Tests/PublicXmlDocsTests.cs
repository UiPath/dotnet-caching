using UiPath.Caching.Tests;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The packed XML docs of the migration library, against its own metadata.</summary>
public class PublicXmlDocsTests
{
    [Fact]
    public void The_docs_hold_only_members_callers_outside_the_assembly_see()
    {
        PublicXmlDocs.Ids(typeof(IRouter).Assembly).Should().NotBeEmpty();
        PublicXmlDocs.HiddenIds(typeof(IRouter).Assembly).Should().BeEmpty();
    }

    [Theory]
    [InlineData("T:UiPath.Caching.Migration.AddResult")]
    [InlineData("P:UiPath.Caching.Migration.AddResult.SettleWithin")]
    public void A_public_member_keeps_its_doc(string id) => PublicXmlDocs.Ids(typeof(IRouter).Assembly).Should().Contain(id);
}
