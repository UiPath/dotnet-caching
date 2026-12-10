using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The registration evidence of an instance move that the start and copy gates read in each node's advert.</summary>
/// <param name="rules">What the node does for a group, including the state it acts on.</param>
/// <param name="receiving">Whether the group's caches read their invalidations on the destination.</param>
internal sealed class InstanceEvidenceTokens(InstanceMoveRegistrationEvidence evidence, IReadOnlyList<string> groups, Func<string, GroupRules> rules, Func<string, bool> receiving) : IAdvertisementTokens
{
    private const string IdentityConflict = "identity_conflict";

    /// <summary>Whether the set and stream caches of a node that acts on <paramref name="state"/> read both instances.</summary>
    public static bool ReadsBoth(ActedState state) =>
        state.State is KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied;

    public void AddTo(List<string> tokens)
    {
        tokens.AddRange(evidence.Tokens());
        foreach (var group in groups)
        {
            var current = rules(group);
            if (current.Acting is { } state && !current.Alerts.Contains(IdentityConflict))
            {
                tokens.AddRange(InstanceMoveRegistrationEvidence.Tokens(group, $"{state.Ep}:{state.Id}", ReadsBoth(state), receiving(group)));
            }
        }
    }
}
