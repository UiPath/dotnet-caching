using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal readonly record struct KeyMovePlan(KeyMoveMode Mode, GroupRules Rules)
{
    public ActedState? Act => Rules.Acting;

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
