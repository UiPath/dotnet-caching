using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

internal static class KeyExistence
{
    // The plane is read only after the cancellation check: its first read builds the data view.
    public static async ValueTask<bool?> ExistsAsync(IKeyMovePlane? plane, KeyMoveData? data, string key, ISchedulePoint schedule, SchedulePointStep step, bool propagateFailures, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        data ??= plane?.Data;
        if (data is null || !data.IsConnected())
        {
            return null;
        }

        await schedule.AtAsync(step).ConfigureAwait(false);
        try
        {
            return await data.Db.KeyExistsAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false);
        }
        catch (Exception ex) when (!propagateFailures && (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested))
        {
            return null;
        }
    }
}
