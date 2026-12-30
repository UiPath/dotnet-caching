namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads the answer of <see cref="MoveScripts.SampleWitnessManyScript"/>, all of it or nothing.</summary>
internal static class WitnessBatchReply
{
    private const int FieldsPerKey = 7;

    /// <summary>One sample per key, or null for a refusal and for any answer that is not in the expected form.</summary>
    public static WitnessSample[]? Parse(RedisResult reply, string id, int keys)
    {
        if (reply.IsNull || reply.Resp2Type != ResultType.Array || (RedisResult[]?)reply is not { } parts)
        {
            return null;
        }

        var reader = new Reader(parts);
        if (!reader.TryText(out var identity) || identity != id ||
            !reader.TryMembers(out var tokens) || !reader.TryMembers(out var peers) ||
            reader.Left != keys * FieldsPerKey)
        {
            return null;
        }

        var checkpoints = new WitnessSets(tokens, peers);
        var samples = new WitnessSample[keys];
        for (var i = 0; i < keys; i++)
        {
            if (!reader.TryTextOrNull(out var value) || !reader.TrySize(out var tokenCount) || !reader.TrySize(out var peerCount) ||
                !reader.TryDigest(out var tokenDigest) || !reader.TryDigest(out var peerDigest))
            {
                return null;
            }

            samples[i] = new WitnessSample(identity, value, default, checkpoints, new WitnessSummary(tokenCount, tokenDigest, peerCount, peerDigest));
        }

        return samples;
    }

    // Each step checks the type of what it takes and moves on only when it fits.
    private struct Reader(RedisResult[] parts)
    {
        private int _at;

        public readonly int Left => parts.Length - _at;

        public bool TryTextOrNull(out RedisValue value)
        {
            value = RedisValue.Null;
            if (Left == 0 || !(parts[_at].IsNull || parts[_at].Resp2Type == ResultType.BulkString))
            {
                return false;
            }

            value = (RedisValue)parts[_at++];
            return true;
        }

        public bool TryText(out RedisValue value) => TryTextOrNull(out value) && !value.IsNull;

        public bool TrySize(out long size)
        {
            size = 0;
            if (Left == 0 || parts[_at].IsNull || parts[_at].Resp2Type != ResultType.Integer)
            {
                return false;
            }

            size = (long)parts[_at++];
            return size >= 0;
        }

        public bool TryMembers(out RedisValue[] members)
        {
            members = [];
            if (!TrySize(out var count) || count > Left)
            {
                return false;
            }

            members = count == 0 ? [] : new RedisValue[count];
            for (var i = 0; i < members.Length; i++)
            {
                if (!TryText(out members[i]))
                {
                    return false;
                }
            }

            return true;
        }

        public bool TryDigest(out WitnessDigest digest)
        {
            digest = default;
            if (!TryNumberOrNull(out var count) || !TryNumberOrNull(out var sum))
            {
                return false;
            }

            digest = WitnessDigest.Parse(count, sum);
            return true;
        }

        private bool TryNumberOrNull(out RedisValue number) => TryTextOrNull(out number) && (number.IsNull || number.TryParse(out long _));
    }
}
