using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed partial class KeyMoveClient<T>
{
    public ValueTask<WriteResult> FillAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? stored, CancellationToken cancellationToken)
    {
        var plan = PlanFor(write: true);
        return plan.Mode == KeyMoveMode.Plain ? _p.Plain.FillAsync(key, value, deadline, stored, cancellationToken) : FillManagedAsync(key, value, deadline, stored, plan, cancellationToken);
    }

    private static bool FillsInPlace(KeyMoveMode mode) => mode is KeyMoveMode.Preparing or KeyMoveMode.Switching or KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4;

    private static long CreatedCode(bool created) => created ? MoveScripts.Published : MoveScripts.DestinationExists;

    private static FillBox<T>? BoxForWinner(long code, FillBox<T>? box) => code == MoveScripts.DestinationExists ? box : null;

    private static SchedulePointStep FillPoint(KeyMoveMode mode) => mode switch
    {
        KeyMoveMode.Preparing or KeyMoveMode.Switching => SchedulePointStep.SourceSet,
        KeyMoveMode.Done => SchedulePointStep.StandardWrite,
        _ => SchedulePointStep.Fill,
    };

    private static (WriteResult Result, bool Rerun) WriteFillOutcome(long code, AdmittedUnit unit) => code switch
    {
        MoveScripts.IdentityMismatch when unit.Readmit() => (default, true),
        MoveScripts.IdentityMismatch or MoveScripts.DestinationExists => (WriteOutcome.NotSent, false),
        _ => (WriteOutcome.Committed, false),
    };

    private static void KeepFillWinner(FillBox<T> box, PathRead<T> held)
    {
        box.Lost = true;
        box.Unreadable = held.Kind == ReadOutcome.Unreadable;
        if (held.Kind == ReadOutcome.Found)
        {
            box.Stored = held.Value;
            box.StoredExpiration = held.Expiration;
            box.Uncached = held.Uncached;
        }
        else
        {
            box.Stored = null;
            box.StoredExpiration = null;
            box.Uncached = false;
        }
    }

    // A fill uses NX to write a value just made by the origin. If the key exists, the fill writes nothing and returns the stored value in the box.
    private async ValueTask<WriteResult> FillManagedAsync(string key, T value, DateTimeOffset? deadline, FillBox<T>? box, KeyMovePlan plan, CancellationToken cancellationToken)
    {
        var px = deadline is { } at ? MillisecondsLeft(at) : MoveScripts.NoExpiry;
        if (deadline is not null && px < 1)
        {
            return WriteOutcome.NotSent;
        }

        var run = 0;
        while (true)
        {
            plan = await SettleWaitAsync(plan, cancellationToken).ConfigureAwait(false);
            if (plan.Mode == KeyMoveMode.Plain)
            {
                return await _p.Plain.FillAsync(key, value, deadline, box, cancellationToken).ConfigureAwait(false);
            }

            if (CreateIsClosed(plan.Mode))
            {
                throw Unavailable();
            }

            var (admitted, replan) = await AdmitAsync(promotion: false, plan.Act?.Id, cancellationToken).ConfigureAwait(false);
            if (replan)
            {
                CheckAdmissionRerun(run++);
                await Task.Delay(_options.AdmissionPoll, _p.Clock, cancellationToken).ConfigureAwait(false);
                plan = PlanFor(write: true);
                run++;
                continue;
            }

            using var unit = admitted ?? throw Unavailable();
            var (result, rerun) = await FillOnceAsync(key, value, px, plan.Mode, unit, box, cancellationToken).ConfigureAwait(false);
            if (!rerun)
            {
                return result;
            }

            Count(IdentityRerun);
            if (run++ >= _options.MaxReruns)
            {
                return WriteOutcome.NotSent;
            }

            plan = PlanFor(write: true);
            run++;
        }
    }

    private async ValueTask<(WriteResult Result, bool Rerun)> FillOnceAsync(string key, T value, long px, KeyMoveMode mode, AdmittedUnit unit, FillBox<T>? box, CancellationToken cancellationToken)
    {
        var source = mode is KeyMoveMode.Preparing or KeyMoveMode.Switching;
        var onL = FillsInPlace(mode);
        if (cancellationToken.IsCancellationRequested || Data is not { } data || !data.IsConnected() || SourceUnavailable(source))
        {
            return (WriteOutcome.NotSent, false);
        }

        var n = Standard(key);
        if (EncodeFill(value, mode, out var lease) is not { } bytes)
        {
            return (WriteOutcome.NotSent, false);
        }

        using var format = lease;
        long code;
        try
        {
            await At(FillPoint(mode)).ConfigureAwait(false);
            code = mode switch
            {
                KeyMoveMode.Preparing or KeyMoveMode.Switching => await Source.SetAsync(key, unit.Id, bytes, px, true).ConfigureAwait(false),
                KeyMoveMode.Done => CreatedCode(await data.Db.StringSetAsync(Key(n), bytes, Expiry(px), When.NotExists, Master).ConfigureAwait(false)),
                KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4 => await data.Scripts.FillAsync(ReverseFenced(data, key), unit.Id, bytes, px, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false),

                // copying and copied, and returning, whose Src is N: G refuses forward promoters on lagging nodes.
                _ => await data.Scripts.FillAsync(Fenced(data, n), unit.Id, bytes, px, MoveScripts.NewNonce(), FenceTtlMs).ConfigureAwait(false),
            };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return (Typed(WriteOutcome.Unknown), false);
        }

        if (BoxForWinner(code, box) is { } winner)
        {
            // The losing fill returns the winner's value under the original fill mark.
            var held = onL
                ? Interpret(await SourceSnapAsync(key, SchedulePointStep.ReadSource, cancellationToken).ConfigureAwait(false), Source.Codec)
                : Interpret(await SnapAsync(n, replica: false, SchedulePointStep.ReadDestinationOnMaster, cancellationToken).ConfigureAwait(false), _p.Standard, authoritativeNull: true);
            KeepFillWinner(winner, held);
        }

        return WriteFillOutcome(code, unit);
    }

    private bool CreateIsClosed(KeyMoveMode mode) => mode is KeyMoveMode.Unavailable or KeyMoveMode.Union ||
        (_p.NoOrigin && (mode == KeyMoveMode.Switching || KeyMovePlanning.IsReverseWrite(mode)));

    private byte[]? EncodeFill(T value, KeyMoveMode mode, out WriteLease lease)
    {
        lease = default;
        try
        {
            return FillsInPlace(mode) ? Source.Codec.Encode(value, out lease) : _p.Standard.Encode(value);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && ex is not OperationCanceledException)
        {
            return null;
        }
    }

}
