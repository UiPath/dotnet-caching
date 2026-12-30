using System.Text;

namespace UiPath.Caching.Migration;

/// <summary>A router's entry in the node hash, <c>kind=router;inst=..;build=..;mig=t1+t2[;left=1]</c>, with no <c>vr</c> field, so the format negotiation does not count it.</summary>
internal sealed record RouterAdvertisement(string Instance, string Build, IReadOnlyList<string> Tokens, bool Left = false)
{
    /// <summary>The router reports <see cref="RouterMode.BypassLibrary"/>.</summary>
    public const string Bypass = "byp";

    public const string Cutover = "cut=";

    public const string SwitchedPrefix = "sw=";

    public const string ScopePrefix = "ap=";

    public const string ApplicationSourcePrefix = "as=";

    /// <summary>Appended to the node id, so a process's router entry and its library advertisement are two fields.</summary>
    public const string FieldSuffix = "#router";

    /// <summary>In place of <see cref="FieldSuffix"/> for a process whose router has not started, so its entry can neither replace the router's own nor outlive the removal of its own field.</summary>
    public const string StartingSuffix = "#start";

    /// <summary>The process is starting and acts on no group yet: it holds the start of an instance move, and no step of a key move waits for it.</summary>
    public const string Starting = "st";

    private const string Kind = "router";

    /// <summary>The application the entry belongs to, from its <c>ap</c> token; null for an entry that names none.</summary>
    public string? Scope => Tokens.FirstOrDefault(token => token.StartsWith(ScopePrefix, StringComparison.Ordinal))?[ScopePrefix.Length..];

    /// <summary>The application's own source identity, from its <c>as</c> token: the id its library nodes advertise under and name their stream groups by. Null for an entry that names none.</summary>
    public string? ApplicationSource => Tokens.FirstOrDefault(token => token.StartsWith(ApplicationSourcePrefix, StringComparison.Ordinal)) is { } token
        ? Uri.UnescapeDataString(token[ApplicationSourcePrefix.Length..])
        : null;

    /// <summary>Unknown fields and empty tokens are skipped; a text that is not a router entry does not parse.</summary>
    public static bool TryParse(string text, [NotNullWhen(true)] out RouterAdvertisement? advertisement)
    {
        advertisement = null;
        string? kind = null, instance = null, build = null;
        string[] tokens = [];
        var left = false;
        foreach (var field in text.Split(';'))
        {
            var separator = field.IndexOf('=', StringComparison.Ordinal);
            if (separator < 0)
            {
                continue;
            }

            var value = field[(separator + 1)..];
            switch (field[..separator])
            {
                case "kind":
                    kind = value;
                    break;
                case "inst":
                    instance = Unescape(value);
                    break;
                case "build":
                    build = Unescape(value);
                    break;
                case "mig":
                    tokens = Unescape(value).Split('+', StringSplitOptions.RemoveEmptyEntries);
                    break;
                case "left":
                    left = value == "1";
                    break;
            }
        }

        if (kind != Kind || instance is null)
        {
            return false;
        }

        advertisement = new RouterAdvertisement(instance, build ?? string.Empty, tokens, left);
        return true;
    }

    public bool Has(string token) => Tokens.Contains(token, StringComparer.Ordinal);

    public string Encode()
    {
        var text = new StringBuilder();
        text.Append("kind=").Append(Kind)
            .Append(";inst=").Append(Escape(Instance))
            .Append(";build=").Append(Escape(Build))
            .Append(";mig=").Append(Escape(string.Join('+', Tokens)));
        if (Left)
        {
            text.Append(";left=1");
        }

        return text.ToString();
    }

    private static string Escape(string text) =>
        text.Replace("%", "%25", StringComparison.Ordinal)
            .Replace(";", "%3B", StringComparison.Ordinal)
            .Replace("=", "%3D", StringComparison.Ordinal)
            .Replace("|", "%7C", StringComparison.Ordinal);

    private static string Unescape(string text) =>
        text.Replace("%7C", "|", StringComparison.Ordinal)
            .Replace("%3D", "=", StringComparison.Ordinal)
            .Replace("%3B", ";", StringComparison.Ordinal)
            .Replace("%25", "%", StringComparison.Ordinal);
}
