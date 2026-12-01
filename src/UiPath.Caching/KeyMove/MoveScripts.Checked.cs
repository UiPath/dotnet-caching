using StackExchange.Redis;
using UiPath.Caching.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class MoveScripts
{
    private const string CheckedEffectScript = """
        local function check(command, ...)
          local reply = redis.pcall(command, ...)
          if type(reply) == 'table' and reply.err then
            error("checked move command '" .. command .. "': " .. reply.err)
          end
          return reply
        end
        local function value(index)
          if ARGV[index] == '0' then return false end
          return ARGV[index + 1]
        end
        if check('HGET', KEYS[1], 'id') ~= ARGV[1]
          or check('GET', KEYS[2]) ~= value(2)
          or check('GET', KEYS[3]) ~= value(4)
          or check('GET', KEYS[4]) ~= value(6)
          or check('SISMEMBER', KEYS[5], ARGV[11]) ~= 0 then return 0 end
        local next = value(8)
        if not next then
          check('DEL', KEYS[3])
        elseif ARGV[10] == '-1' then
          check('SET', KEYS[3], next)
        else
          check('SET', KEYS[3], next, 'PX', ARGV[10])
        end
        check('SADD', KEYS[5], ARGV[11])
        return 1
        """;

    internal async Task<CheckedMoveResult> CheckedEffectAsync(
        CheckedMoveKeys keys, CheckedMoveExpectation expected, RedisValue value, long lifetime, string token)
    {
        CheckLife(lifetime, nameof(lifetime));
        ArgumentException.ThrowIfNullOrEmpty(expected.Id);
        ArgumentException.ThrowIfNullOrEmpty(token);
        if (UsesScripts)
        {
            return await CheckedScriptAsync(keys, expected, value, lifetime, token).ConfigureAwait(false);
        }

        return await WatchedOfAsync(
            () => TryCheckedEffectAsync(keys, expected, value, lifetime, token),
            exhausted: static () => new CheckedMoveResult(
                CheckedMoveOutcome.Refused,
                $"A checked move transaction aborted {MaxWatchAborts} times while its conditions held.")).ConfigureAwait(false);
    }

    private static bool QueueAborted(RedisServerException exception) => exception.Message.StartsWith("EXECABORT", StringComparison.OrdinalIgnoreCase);

    private async Task<CheckedMoveResult> CheckedScriptAsync(
        CheckedMoveKeys keys, CheckedMoveExpectation expected, RedisValue value, long lifetime, string token)
    {
        static RedisValue Present(RedisValue value) => value.IsNull ? "0" : "1";
        static RedisValue Argument(RedisValue value) => value.IsNull ? RedisValue.EmptyString : value;
        try
        {
            var reply = await _db.ScriptEvaluateAsync(
                CheckedEffectScript,
                [keys.Control, keys.Fence, keys.Data, keys.Marker, keys.Tokens],
                [
                    expected.Id, Present(expected.Fence), Argument(expected.Fence), Present(expected.Data), Argument(expected.Data),
                    Present(expected.Marker), Argument(expected.Marker), Present(value), Argument(value), Ttl(lifetime), token,
                ],
                Master).ConfigureAwait(false);
            return new CheckedMoveResult((long)reply == 1 ? CheckedMoveOutcome.Applied : CheckedMoveOutcome.Refused);
        }
        catch (RedisServerException ex) when (ex.Message.Contains("checked move command '", StringComparison.Ordinal))
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message);
        }
    }

    private async Task<CheckedMoveResult?> TryCheckedEffectAsync(
        CheckedMoveKeys keys, CheckedMoveExpectation expected, RedisValue value, long lifetime, string token)
    {
        var transaction = _db.CreateTransaction();
        var checks = new[]
        {
            transaction.AddCondition(Condition.HashEqual(keys.Control, StateFields.Id, expected.Id)),
            transaction.AddCondition(Condition.StringEqual(keys.Fence, expected.Fence)),
            transaction.AddCondition(Condition.StringEqual(keys.Data, expected.Data)),
            transaction.AddCondition(Condition.StringEqual(keys.Marker, expected.Marker)),
            transaction.AddCondition(Condition.SetNotContains(keys.Tokens, token)),
        };
        TimeSpan? expiry = value.IsNull || lifetime == NoExpiry ? null : TimeSpan.FromMilliseconds(lifetime);
        var effect = value.IsNull
            ? transaction.KeyDeleteAsync(keys.Data, Master)
            : transaction.StringSetAsync(keys.Data, value, expiry, When.Always, Master);
        var add = transaction.SetAddAsync(keys.Tokens, token, Master);
        bool executed;
        try
        {
            executed = await transaction.ExecuteAsync(Master).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (QueueAborted(ex) || RedisUtils.IsDenied(ex) || ex.Message.StartsWith("ERR EXEC without MULTI", StringComparison.OrdinalIgnoreCase))
        {
            // The client also faults the queued tasks when the transaction itself fails.
            _ = effect.Exception;
            _ = add.Exception;

            // EXECABORT proves the queue was discarded. A bare refusal does not prove that MULTI started.
            var outcome = QueueAborted(ex) ? CheckedMoveOutcome.Refused : CheckedMoveOutcome.Unknown;
            return new CheckedMoveResult(outcome, ex.Message);
        }

        if (!executed)
        {
            return checks.All(static c => c.WasSatisfied) ? null : new CheckedMoveResult(CheckedMoveOutcome.Refused);
        }

        try
        {
            await Task.WhenAll(effect, add).ConfigureAwait(false);
            return new CheckedMoveResult(CheckedMoveOutcome.Applied);
        }
        catch (RedisServerException ex)
        {
            return new CheckedMoveResult(CheckedMoveOutcome.Unknown, ex.Message);
        }
    }
}
