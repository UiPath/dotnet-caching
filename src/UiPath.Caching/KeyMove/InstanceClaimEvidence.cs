using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class InstanceClaimEvidence(ClaimStore src, ClaimStore dst, IGenerationSource generations)
{
    public static ClaimOutcome Check(ClaimRecord record, string? field, string token, bool open)
    {
        if (record.Malformed)
        {
            return ClaimOutcome.Failed;
        }

        if (record.Live.Any(move => move.Key != field || move.Value.Token != token))
        {
            return ClaimOutcome.Refused;
        }

        return field is null || HasClaim(record, field, token, open) ? ClaimOutcome.Done : ClaimOutcome.Failed;
    }

    public static bool HasClaim(ClaimRecord record, string field, string token, bool open) =>
        record.Moves.TryGetValue(field, out var value) && value.Token == token && value.IsLive && (!open || value.Status == ClaimGrammar.Open);

    public static bool IsOlderIdle(ClaimValue? value, string token) =>
        value is { Status: ClaimGrammar.Idle } && value.Token != token;

    public static ClaimOutcome CheckSingle(ClaimRecord here, ClaimRecord other, string field, string token, bool open, bool restore)
    {
        var current = here.Moves.GetValueOrDefault(field);
        if (restore && (current is null || IsOlderIdle(current, token)))
        {
            var available = Check(here, null, token, open: false);
            return available == ClaimOutcome.Done ? Check(other, null, token, open: false) : available;
        }

        return here.Malformed || !HasClaim(here, field, token, open) ? ClaimOutcome.Failed : Check(other, null, token, open: false);
    }

    public async Task<GenerationPair?> ReadGenerationsAsync(CancellationToken cancellationToken)
    {
        try
        {
            return await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    public async Task<bool> ShowsMirrorPendAsync(string field, ClaimValue expected, ServerGeneration generation, CancellationToken cancellationToken)
    {
        try
        {
            var destination = await dst.ReadAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            return !destination.Malformed && destination.Moves.GetValueOrDefault(field) == expected &&
                await generations.ReadAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false) == generation;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    // Sample after PEND or OPEN. A promotion on either instance invalidates the observation.
    // A mirror restore reads the Dst first: a Src that still shows the claim afterwards proves no later move had settled on the Dst when it was read.
    public async Task<(ClaimRecord Src, ClaimRecord Dst)?> ReadAsync(GenerationPair before, CancellationToken cancellationToken, bool dstFirst = false)
    {
        try
        {
            var first = await (dstFirst ? dst : src).ReadAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            var second = await (dstFirst ? src : dst).ReadAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            var (source, destination) = dstFirst ? (second, first) : (first, second);
            var afterDst = await generations.ReadAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false);
            var afterSrc = await generations.ReadAsync(RecordSide.Src, cancellationToken).ConfigureAwait(false);
            return afterDst == before.Dst && afterSrc == before.Src ? (source, destination) : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    public async Task<ClaimOutcome> CheckSingleAsync(GenerationPair generation, RecordSide local, string field, string token, bool open, bool restore, CancellationToken cancellationToken)
    {
        if (await ReadAsync(generation, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return ClaimOutcome.Failed;
        }

        return local == RecordSide.Src ? CheckSingle(pair.Src, pair.Dst, field, token, open, restore) : CheckSingle(pair.Dst, pair.Src, field, token, open, restore);
    }
}
