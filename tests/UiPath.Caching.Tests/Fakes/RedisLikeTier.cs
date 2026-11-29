// The fixture's proxies implement RedisLikeTier.ICacheTier, which is internal to this assembly.
[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("DynamicProxyGenAssembly2")]

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Makes a double that stands for a Redis tier one the library knows: it has met no windowed frame and keeps bounds, so the layered cache keeps its reads as over Redis.</summary>
internal static class RedisLikeTier
{
    /// <summary>A Redis-like tier for a fixture that builds its own substitutes: the fixture fills the members of <see cref="ICache"/> as before, and the test sets <see cref="IFrameTier.KeepsBounds"/>.</summary>
    public interface ICacheTier : ICache, IFrameTier
    {
    }

    /// <summary>A substitute for <typeparamref name="T"/> that also answers as such a tier.</summary>
    public static T For<T>()
        where T : class
    {
        var tier = Substitute.For<T, IFrameTier>();
        ((IFrameTier)tier).KeepsBounds.Returns(true);
        return tier;
    }

    /// <summary>As <see cref="For{T}"/>, with a second interface.</summary>
    public static T For<T, T2>()
        where T : class
        where T2 : class
    {
        var tier = Substitute.For([typeof(T), typeof(T2), typeof(IFrameTier)], []);
        ((IFrameTier)tier).KeepsBounds.Returns(true);
        return (T)tier;
    }

    /// <summary>Freezes a Redis-like <see cref="ICache"/> in <paramref name="fixture"/>, filled by it as a frozen <see cref="ICache"/> would be.</summary>
    public static ICache Freeze(AutoFixture.IFixture fixture)
    {
        var tier = AutoFixture.FixtureFreezer.Freeze<ICacheTier>(fixture);
        tier.MetWindowedFrame.Returns(false);
        tier.KeepsBounds.Returns(true);
        AutoFixture.FixtureRegistrar.Inject<ICache>(fixture, tier);
        return tier;
    }
}
