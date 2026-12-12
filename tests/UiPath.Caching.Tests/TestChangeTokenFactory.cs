namespace UiPath.Caching.Tests;

public class TestChangeTokenFactory(Func<string, ITopic<ICacheEvent>, ICacheChangeToken> func) : IChangeTokenFactory
{
    private readonly Func<string, ITopic<ICacheEvent>, ICacheChangeToken> _func = func;

    public ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, string cacheName, Type entryType)
    {
        return _func(token, topic);
    }
}
