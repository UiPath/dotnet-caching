namespace UiPath.Caching.Migration;

/// <summary>
/// The topic provider of one stack, asked of its topic factory once per start attempt: the maintenance check, the routing and the host options all read this instance, so the factory is not asked again for each of them. It belongs to the stack's own service provider, not to the factory, so two stacks that share a stateful factory never replace each other's provider. A provider that failed to resolve is not kept.
/// </summary>
internal sealed class StackTopics
{
    private static readonly ConditionalWeakTable<IServiceProvider, StackTopics> Owned = [];

    private readonly Lock _gate = new();
    private readonly Func<ITopicFactory> _factory;
    private ITopicProvider? _provider;

    internal StackTopics(Func<ITopicFactory> factory) => _factory = factory;

    /// <summary>The provider of the stack, resolved on the first ask since the last <see cref="Forget"/>.</summary>
    internal ITopicProvider Provider
    {
        get
        {
            lock (_gate)
            {
                return _provider ??= _factory().Get();
            }
        }
    }

    /// <summary>The topics of the stack served by <paramref name="stack"/>.</summary>
    internal static StackTopics For(IServiceProvider stack) => Owned.GetValue(stack, owner => new StackTopics(owner.GetRequiredService<ITopicFactory>));

    /// <summary>Forgets the kept provider, so the start attempt that begins asks the factory afresh.</summary>
    internal void Forget()
    {
        lock (_gate)
        {
            _provider = null;
        }
    }
}
