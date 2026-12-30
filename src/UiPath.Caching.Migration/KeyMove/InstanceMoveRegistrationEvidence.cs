namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Facts emitted by each node's instance-move registration.</summary>
internal sealed record InstanceMoveRegistrationEvidence(bool UsesLibraryOnly, bool IndependentSlots)
{
    public const string OldLibraryRemoved = "lo";
    public const string SlotIndependent = "im_slot_independent";

    public static string ReadsBoth(string group, StateRecord state) => ReadsBoth(group, state.Identity);

    public static string ReadsBoth(string group, string identity) => $"im_sw={group}@{identity}";

    public static string ReceivingGroupsReady(string group, StateRecord state) => ReceivingGroupsReady(group, state.Identity);

    public static string ReceivingGroupsReady(string group, string identity) => $"im_sg={group}@{identity}";

    /// <summary>The token of a node that runs its writes to a side without scripts; an older build sends none.</summary>
    public static string WithoutScripts(RecordSide side) => "im_ns=" + SideCapabilities.Label(side);

    /// <summary>The readiness of one group under <paramref name="identity"/>, as <see cref="StateRecord.Identity"/> writes it.</summary>
    public static IEnumerable<string> Tokens(string group, string identity, bool readsBoth, bool receivingGroupsReady)
    {
        if (readsBoth)
        {
            yield return ReadsBoth(group, identity);
        }

        if (receivingGroupsReady)
        {
            yield return ReceivingGroupsReady(group, identity);
        }
    }

    /// <summary>The node's own facts, whatever the state of its groups.</summary>
    public IEnumerable<string> Tokens()
    {
        if (UsesLibraryOnly)
        {
            yield return OldLibraryRemoved;
        }

        if (IndependentSlots)
        {
            yield return SlotIndependent;
        }
    }
}
