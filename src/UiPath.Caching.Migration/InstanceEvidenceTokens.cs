using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The registration evidence of an instance move that the start and copy gates read in each node's advert.</summary>
internal sealed class InstanceEvidenceTokens(InstanceMoveRegistrationEvidence evidence, IReadOnlyList<string> groups, Func<string, GroupRules> rules, Func<string, bool> receiving, Func<string, StateRecord?>? awaited = null, Func<RecordSide, bool>? withoutScripts = null) : IAdvertisementTokens
{
    private static readonly RecordSide[] Sides = [RecordSide.Src, RecordSide.Dst];

    /// <summary>Whether the set and stream caches of a node that acts on <paramref name="state"/> read both instances.</summary>
    public static bool ReadsBoth(ActedState state) =>
        state.State is KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied;

    public void AddTo(List<string> tokens)
    {
        tokens.AddRange(evidence.Tokens());
        if (withoutScripts is not null)
        {
            tokens.AddRange(Sides.Where(withoutScripts).Select(InstanceMoveRegistrationEvidence.WithoutScripts));
        }

        foreach (var group in groups)
        {
            var current = rules(group);
            if (current.Acting is { } state && !current.Alerts.Any(KeyMoveGateIds.IsIdentityConflict))
            {
                tokens.AddRange(InstanceMoveRegistrationEvidence.Tokens(group, $"{state.Ep}:{state.Id}", ReadsBoth(state), receiving(group)));
            }
            else if (awaited?.Invoke(group) is { } pending)
            {
                // Its caches take the rules of the state only once it is durable, and those read both instances.
                tokens.AddRange(InstanceMoveRegistrationEvidence.Tokens(group, pending.Identity, ReadsBoth(ActedState.From(pending)), receiving(group)));
            }
        }
    }
}
