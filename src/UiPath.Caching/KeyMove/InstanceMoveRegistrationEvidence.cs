namespace UiPath.Caching.KeyMove;

/// <summary>Facts emitted by each node's instance-move registration.</summary>
internal sealed record InstanceMoveRegistrationEvidence(bool UsesLibraryOnly, bool IndependentSlots)
{
    public const string OldLibraryRemoved = "lo";
    public const string SlotIndependent = "im_slot_independent";

    public static string ReadsBoth(string group, StateRecord state) => $"im_sw={group}@{state.Identity}";

    public static string ReceivingGroupsReady(string group, StateRecord state) => $"im_sg={group}@{state.Identity}";

    public IEnumerable<string> Tokens(string group, StateRecord state, bool readsBoth, bool receivingGroupsReady)
    {
        if (UsesLibraryOnly)
        {
            yield return OldLibraryRemoved;
        }

        if (IndependentSlots)
        {
            yield return SlotIndependent;
        }

        if (readsBoth)
        {
            yield return ReadsBoth(group, state);
        }

        if (receivingGroupsReady)
        {
            yield return ReceivingGroupsReady(group, state);
        }
    }
}
