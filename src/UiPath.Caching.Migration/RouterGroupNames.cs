namespace UiPath.Caching.Migration;

/// <summary>The characters a router group name cannot hold: the node entry joins tokens with <c>+</c>, a token names its value after <c>=</c> and a key move epoch after <c>@</c>, and the switch record puts the group in a <c>{}</c> hash tag.</summary>
internal static class RouterGroupNames
{
    public const string ForbiddenText = "+ @ = { }";

    private static readonly char[] Forbidden = ['+', '@', '=', '{', '}'];

    public static bool IsValid(string group) => group.IndexOfAny(Forbidden) < 0;

    public static void ThrowIfInvalid(string group, string paramName)
    {
        if (!IsValid(group))
        {
            throw new ArgumentException($"Group '{group}' contains one of {ForbiddenText}, which the router's node entry and Redis keys use as separators.", paramName);
        }
    }
}
