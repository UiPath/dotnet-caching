using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

internal static class InstanceStates
{
    public static StateRecord Record(string state, long ep, string id = "id", bool durable = true, string direction = MoverPasses.Forward, string swept = "") =>
        new(state, direction, ep, id, durable, 0, string.Empty, null, "items", StateRecord.HashOfCaches("items"), string.Empty, swept, string.Empty, string.Empty);

    public static ActedState Acted(string state, long ep, string direction = MoverPasses.Forward) => ActedState.From(Record(state, ep, direction: direction));
}
