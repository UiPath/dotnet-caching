namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class MoveScripts
{
    // Per key: data, token digest, peer digest, tokens, peer witnesses. Each value is read by its own GET, so a key of another type fails the call as it fails a single read.
    // What is missing is false, which keeps its place in the list as a null.
    internal const string SampleWitnessManyScript = """
        local identity = redis.call('HGET', KEYS[1], 'id')
        if identity ~= ARGV[1] then return false end
        local tokens, peers = redis.call('SMEMBERS', KEYS[2]), redis.call('SMEMBERS', KEYS[3])
        local out = {identity, #tokens}
        for i = 1, #tokens do out[#out + 1] = tokens[i] end
        out[#out + 1] = #peers
        for i = 1, #peers do out[#out + 1] = peers[i] end
        local n = #out
        for at = 4, #KEYS, 5 do
            local token_digest, peer_digest = redis.call('HMGET', KEYS[at + 1], 'n', 's'), redis.call('HMGET', KEYS[at + 2], 'n', 's')
            out[n + 1] = redis.call('GET', KEYS[at])
            out[n + 2] = redis.call('SCARD', KEYS[at + 3])
            out[n + 3] = redis.call('SCARD', KEYS[at + 4])
            out[n + 4] = token_digest[1]
            out[n + 5] = token_digest[2]
            out[n + 6] = peer_digest[1]
            out[n + 7] = peer_digest[2]
            n = n + 7
        end
        return out
        """;

    /// <summary>The summary samples of keys that share their control record and checkpoint sets, in the order of the keys; null when the control refused, scripts are off or the answer is not in the expected form.</summary>
    internal async Task<WitnessSample[]?> SampleWitnessManyAsync(InstanceWitnessKeys[] keys, string id)
    {
        const int shared = 3;
        const int perKey = 5;
        var first = keys[0];
        var names = new RedisKey[shared + perKey * keys.Length];
        (names[0], names[1], names[2]) = (first.Key.Effect.Control, first.Checkpoints.Tokens, first.Checkpoints.PeerWitnesses);
        for (var i = 0; i < keys.Length; i++)
        {
            var (key, at) = (keys[i].Key, shared + perKey * i);
            (names[at], names[at + 1], names[at + 2], names[at + 3], names[at + 4]) = (key.Effect.Data, key.TokenDigest, key.PeerDigest, key.Effect.Tokens, key.PeerWitnesses);
        }

        return await EvaluateAsync(SampleWitnessManyScript, names, [id]).ConfigureAwait(false) is { } reply
            ? WitnessBatchReply.Parse(reply, id, keys.Length)
            : null;
    }
}
