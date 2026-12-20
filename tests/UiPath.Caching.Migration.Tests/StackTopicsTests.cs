using Microsoft.Extensions.DependencyInjection;

namespace UiPath.Caching.Migration.Tests;

public sealed class StackTopicsTests
{
    [Fact]
    public void The_factory_is_asked_once_until_the_next_attempt_forgets_the_provider()
    {
        var provider = Substitute.For<ITopicProvider>();
        var factory = Substitute.For<ITopicFactory>();
        factory.Get(Arg.Any<string?>()).Returns(provider);
        var topics = StackTopics.For(StackOf(factory));

        var first = topics.Provider;
        var second = topics.Provider;
        factory.Received(1).Get(Arg.Any<string?>());

        topics.Forget();
        topics.Provider.Should().BeSameAs(first).And.BeSameAs(second);

        factory.Received(2).Get(Arg.Any<string?>());
    }

    [Fact]
    public void A_provider_that_failed_to_resolve_is_not_kept()
    {
        var factory = Substitute.For<ITopicFactory>();
        factory.Get(Arg.Any<string?>()).Returns(_ => throw new InvalidOperationException("formatters"), _ => Substitute.For<ITopicProvider>());
        var topics = StackTopics.For(StackOf(factory));

        var failed = () => topics.Provider;

        failed.Should().Throw<InvalidOperationException>();
        topics.Provider.Should().NotBeNull();
    }

    [Fact]
    public void Two_stacks_that_share_a_factory_that_alternates_keep_each_its_own_provider_for_the_attempt()
    {
        var streams = Substitute.For<ITopicProvider>();
        var pubSub = Substitute.For<ITopicProvider>();
        var asked = 0;
        var factory = Substitute.For<ITopicFactory>();
        factory.Get(Arg.Any<string?>()).Returns(_ => Interlocked.Increment(ref asked) % 2 == 1 ? streams : pubSub);
        var first = StackTopics.For(StackOf(factory));
        var second = StackTopics.For(StackOf(factory));

        var firstProvider = first.Provider;
        var secondProvider = second.Provider;
        second.Forget();
        var secondAgain = second.Provider;

        firstProvider.Should().BeSameAs(streams);
        secondProvider.Should().BeSameAs(pubSub);
        first.Provider.Should().BeSameAs(streams, "another stack's new attempt does not replace what this one resolved");
        secondAgain.Should().BeSameAs(streams, "the second stack's next attempt asks the factory afresh");
    }

    private static ServiceProvider StackOf(ITopicFactory factory) => new ServiceCollection().AddSingleton(factory).BuildServiceProvider();
}
