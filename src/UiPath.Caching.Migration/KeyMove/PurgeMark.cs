using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The count of the purged keys as the state stores it, and the reservation that last wrote it; both empty for a state that holds none.</summary>
internal readonly record struct PurgeMark(string Count, string Reserve)
{
    public static string Text(long spent) => spent.ToString(CultureInfo.InvariantCulture);

    public static PurgeMark Of(StateRecord state) => new(state.Field(StateFields.StandardPurged), state.Field(StateFields.StandardReserve));
}
