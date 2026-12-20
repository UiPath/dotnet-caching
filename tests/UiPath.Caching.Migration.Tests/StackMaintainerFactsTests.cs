namespace UiPath.Caching.Migration.Tests;

// Whether the stack publishes over streams is asked of the topic factory once per start attempt, however many keys are classified by it.
public sealed class StackMaintainerFactsTests
{
    [Fact]
    public void The_transport_is_resolved_once_whatever_the_number_of_asks()
    {
        var asked = 0;
        var selection = new TransportSelection(() => ++asked > 0);
        var facts = new StackMaintainerFacts(true, null, Selected: selection.Get, ResetSelection: selection.Reset);

        for (var key = 0; key < 50; key++)
        {
            facts.IsSelected.Should().BeTrue();
        }

        asked.Should().Be(1);
    }

    [Fact]
    public void A_new_attempt_asks_again_and_an_answer_that_threw_is_not_kept()
    {
        var asked = 0;
        var fail = true;
        var selection = new TransportSelection(() => ++asked > 0 && !fail ? true : throw new InvalidOperationException("formatter factory"));
        var facts = new StackMaintainerFacts(true, null, Selected: selection.Get, ResetSelection: selection.Reset);

        FluentActions.Invoking(() => facts.IsSelected).Should().Throw<InvalidOperationException>();
        fail = false;
        facts.IsSelected.Should().BeTrue();
        _ = facts.IsSelected;
        asked.Should().Be(2, "the throw was not kept, the answer after it was");

        facts.BeginAttempt();
        _ = facts.IsSelected;

        asked.Should().Be(3);
    }
}
