namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Executes a checked string effect on one side and records a broken contract on the group's state side.</summary>
internal sealed class CheckedMove(
    MoveScripts scripts,
    StateStore store,
    RecordSide side,
    Action<KeyMoveAlert> alert,
    TimeProvider? time = null,
    long tokenLifetime = MoveScripts.DefaultCheckedTokenLifetime)
{
    /// <summary>The alert of a lost contract, which a write of an instance move raises too.</summary>
    internal const string ContractBrokenAlert = "move_contract_broken";

    public async Task<CheckedMoveOutcome> ApplyAsync(
        string group,
        CheckedMoveKeys keys,
        CheckedMoveExpectation expected,
        RedisValue value,
        long lifetime,
        string token,
        RedisKey? peerData = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        MoveScripts.ValidateCheckedEffect(expected, lifetime, token, tokenLifetime);
        var journal = store.Journal;
        ContractEvidence? intent = null;
        CheckedJournalWrite? writeIntent = null;
        if (journal is not null)
        {
            intent = new ContractEvidence(
                token,
                ((byte[]?)keys.Data)!,
                ((byte[]?)keys.Tokens)!,
                (byte[]?)value,
                (byte[]?)peerData.GetValueOrDefault(),
                Prior: (byte[]?)expected.Data,
                HasPrior: true,
                RetryMilliseconds: tokenLifetime);
            writeIntent = await journal.PrepareAsync(group, side, intent).ConfigureAwait(false);
            if (writeIntent is null)
            {
                KeyMoveTelemetry.CountCheckedBusy(group, side, CheckedMoveResult.JournalPending);
                return CheckedMoveOutcome.Busy;
            }
        }

        CheckedMoveResult result;
        try
        {
            result = await scripts.CheckedEffectAsync(keys, expected, value, lifetime, token, time, tokenLifetime, writeIntent, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (intent is not null && !MoveScripts.CheckedWriteWasNotSent(ex))
        {
            await HoldAndAlertAsync(group, token, keys.Data, ex.Message, intent).ConfigureAwait(false);
            throw;
        }

        CountBusy(group, result.BusyReason);

        if (result.ContractError is { } error)
        {
            var pending = result.Outcome == CheckedMoveOutcome.Unknown ? keys.Data : (RedisKey?)null;
            await HoldAndAlertAsync(group, token, pending, error, intent).ConfigureAwait(false);
        }

        if (journal is not null && result.Outcome == CheckedMoveOutcome.Applied)
        {
            try
            {
                await journal.RemoveAsync(group, side, intent!).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                await HoldAndAlertAsync(group, token, keys.Data, $"could not settle the checked write: {ex.Message}", intent).ConfigureAwait(false);
                if (ex is OperationCanceledException)
                {
                    throw;
                }

                return CheckedMoveOutcome.Unknown;
            }
        }

        return result.Outcome;
    }

    /// <summary>Removes the completed group's token sets after the exit gate has fenced its writes.</summary>
    public Task CompleteAsync(IEnumerable<RedisKey> tokenSets, CancellationToken cancellationToken) =>
        scripts.DeleteCheckedTokenSetsAsync(tokenSets, cancellationToken);

    private void CountBusy(string group, string? reason)
    {
        if (reason is not null)
        {
            KeyMoveTelemetry.CountCheckedBusy(group, side, reason);
        }
    }

    private async Task HoldAndAlertAsync(string group, string token, RedisKey? pending, string error, ContractEvidence? intent)
    {
        var reason = $"{StateFields.ContractHoldPrefix}{side}: {error}";
        var held = false;
        if (pending.HasValue && intent is not null && store.Journal is { } journal)
        {
            try
            {
                await journal.MarkFailedAsync(group, side, intent, reason).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // The original durable intent remains detectable as unfinished.
                reason += $" (journal update failed: {ex.Message})";
            }
        }

        try
        {
            held = await store.HoldBrokenContractAsync(group, reason, token, pending).ConfigureAwait(false);
            if (!held)
            {
                reason += " (group state missing)";
            }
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

            alert(new KeyMoveAlert(group, ContractBrokenAlert, detail));
        }
    }
}
