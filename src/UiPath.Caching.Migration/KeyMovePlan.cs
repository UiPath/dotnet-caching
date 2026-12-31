using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal readonly record struct KeyMovePlan(KeyMoveMode Mode, GroupRules Rules)
{
    public ActedState? Act => Rules.Acting;

    /// <summary>The identity in the control records once the instance move of the group took over those of its finished key move; null while the move's own is there, and empty for a caller that needs no record.</summary>
    public string? RecordId { get; init; }

    public string Identity => Act is { } act ? $"{act.Ep}:{act.Id}:{act.Direction}" : string.Empty;

    public string StageName
    {
        get
        {
            if (Act is not { } act)
            {
                return Mode.ToString();
            }

            return KeyMoveStates.NameOf(act.State, act.Direction);
        }
    }

    public bool SameIdentity(KeyMovePlan other) => Act?.Ep == other.Act?.Ep && Act?.Id == other.Act?.Id;
}
