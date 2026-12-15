using System.Text.RegularExpressions;

namespace StartupMethods;

internal static partial class Ordinals
{
    [GeneratedRegex(@"(d__|b__|DisplayClass)\d+(_\d+)?")]
    internal static partial Regex Generated();

    [GeneratedRegex(@"\|\d+(_\d+)?")]
    internal static partial Regex Local();
}
