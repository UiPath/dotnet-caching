using System.Reflection;
using System.Text.RegularExpressions;

namespace UiPath.Caching.Tests;

/// <summary>The scripts of an assembly that format a number with %d, which holds only 32 bits on Redis for Windows (Azure Cache for Redis). %.0f holds 53.</summary>
internal static partial class ScriptNumbers
{
    public static IReadOnlyList<(string Name, string Text)> Scripts(Assembly assembly) =>
        [.. assembly.GetTypes()
            .SelectMany(type => type.GetFields(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            .Where(field => field is { IsLiteral: true } && field.FieldType == typeof(string))
            .Select(field => (Name: $"{field.DeclaringType!.Name}.{field.Name}", Text: (string)field.GetRawConstantValue()!))
            .Where(script => script.Text.Contains("redis.", StringComparison.Ordinal) || script.Text.Contains("string.format", StringComparison.Ordinal))];

    public static IEnumerable<string> Narrow(Assembly assembly) =>
        Scripts(assembly).Where(script => NarrowFormat().IsMatch(script.Text)).Select(script => script.Name);

    [GeneratedRegex(@"string\.format\(\s*'[^']*%[-+ #0-9.]*[di]")]
    private static partial Regex NarrowFormat();
}
