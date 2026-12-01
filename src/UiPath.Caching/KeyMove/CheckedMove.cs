using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>Executes a checked string effect on one side and records a broken contract on the group's state side.</summary>
/// <remarks>Command permissions must remain stable during the move. A confirmed effect still needs the peer witness before acknowledgement.</remarks>
internal sealed class CheckedMove(MoveScripts scripts, StateStore store, RecordSide side, Action<KeyMoveAlert> alert)
{
    public async Task<CheckedMoveOutcome> ApplyAsync(
        string group, CheckedMoveKeys keys, CheckedMoveExpectation expected, RedisValue value, long lifetime, string token)
    {
        var result = await scripts.CheckedEffectAsync(keys, expected, value, lifetime, token).ConfigureAwait(false);
        if (result.ContractError is { } error)
        {
            var pending = result.Outcome == CheckedMoveOutcome.Unknown ? keys.Data : (RedisKey?)null;
            await HoldAndAlertAsync(group, token, pending, error).ConfigureAwait(false);
        }

        return result.Outcome;
    }

    private async Task HoldAndAlertAsync(string group, string token, RedisKey? pending, string error)
    {
        var reason = $"{StateFields.ContractHoldPrefix}{side}: {error}";
        var held = false;
        try
        {
            held = await store.HoldBrokenContractAsync(group, reason, token, pending).ConfigureAwait(false);
        }
        catch (Exception holdError)
        {
            reason += $" (hold write failed: {holdError.Message})";
            if (holdError is OperationCanceledException)
            {
                throw;
            }
        }
        finally
        {
            var detail = held ? reason : $"{reason} (hold unconfirmed)";
            if (!held && pending is { } key)
            {
                detail += $" Pending key '{key}'.";
            }

            alert(new KeyMoveAlert(group, "move_contract_broken", detail));
        }
    }
}
