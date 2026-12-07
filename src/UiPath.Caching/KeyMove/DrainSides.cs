namespace UiPath.Caching.KeyMove;

/// <summary>The two sides of the drain switch, as the drain scripts name them: the old side A and the new side B.</summary>
internal static class DrainSides
{
    public const string Old = "old";
    public const string New = "new";

    /// <summary>The side adds and publishes go to under a control record, the same function the drain scripts run.</summary>
    /// <param name="nPop">The record's <c>np</c>.</param>
    public static string Target(long nPop, string direction, string state)
    {
        if (nPop == 0)
        {
            return Old;
        }

        return direction == MoverPasses.Forward || state == KeyMoveStates.Preparing ? New : Old;
    }
}
