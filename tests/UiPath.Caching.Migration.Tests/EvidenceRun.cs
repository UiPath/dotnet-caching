using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

/// <summary>The failover evidence that the hosts and fleets of the Redis tests move with: what the servers give, or the simple mode in the second run of the CI.</summary>
internal static class EvidenceRun
{
    /// <summary>The environment variable that turns the second run on.</summary>
    public const string Variable = "KEYMOVE_FAILOVER_EVIDENCE";

    public const string Setting = "FailoverEvidence";

    public static bool Simple { get; } = Environment.GetEnvironmentVariable(Variable) == nameof(FailoverEvidence.Simple);

    public static FailoverEvidence Mode => Simple ? FailoverEvidence.Simple : FailoverEvidence.Strong;

    /// <summary>Skips a test of what only the strong evidence does.</summary>
    public static void StrongOnly(string reason) => Assert.SkipWhen(Simple, "Strong failover evidence only: " + reason);

    /// <summary>Forces the simple mode in the settings of a router in the second run.</summary>
    public static void AddTo(IDictionary<string, string?> settings, string keyMove)
    {
        if (Simple)
        {
            settings[$"{keyMove}:{Setting}"] = nameof(FailoverEvidence.Simple);
        }
    }
}
