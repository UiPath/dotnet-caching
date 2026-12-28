using System.Runtime.CompilerServices;

namespace UiPath.Caching.Tests;

/// <summary>Runs the subscription a write starts: at once, unless the test takes it.</summary>
internal static class PeerSubscriptions
{
    private static readonly AsyncLocal<Action<Action>?> Taken = new();

    /// <summary>What a cache does outside the tests.</summary>
    public static Action<Action> Elsewhere { get; private set; } = null!;

    /// <summary>For the rest of the calling test.</summary>
    public static void Take(Action<Action> run) => Taken.Value = run;

    [ModuleInitializer]
    internal static void RunAtOnce()
    {
        Elsewhere = PeerWriteGuard.Elsewhere;
        PeerWriteGuard.Elsewhere = static subscribe => (Taken.Value ?? (static s => s()))(subscribe);
    }
}
