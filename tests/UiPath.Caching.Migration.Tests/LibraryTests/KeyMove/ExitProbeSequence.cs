using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Runs a single-server sequence as a staged exit: the publication leaves the exit pending, and the confirmation completes it.
internal sealed class ExitProbeSequence(ITransitionSequence inner) : ITransitionSequence, IStagedExitSequence
{
    public static readonly TransitionResult Clean = new(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean);

    private static readonly TransitionResult Published = new(TransitionOutcome.BarrierStuck, Detail: "the probe stops the exit after its publication");

    public List<string> Calls { get; } = [];

    public TransitionResult? Publication { get; set; }

    public TransitionResult Settle { get; set; } = Clean;

    public TransitionResult? ResumeSettle { get; set; }

    public TransitionResult? Abandon { get; set; }

    /// <summary>The pair the probe's exit witness scan returns, and the one its servers show.</summary>
    public GenerationPair? Prefence { get; set; }

    /// <summary>The pair the servers show while the scan finds a lost write, for a probe with no <see cref="Prefence"/>.</summary>
    public GenerationPair? LostUnder { get; set; }

    /// <summary>The identity of each state the driver scanned before an exit, in order.</summary>
    public List<string> Prefenced { get; } = [];

    /// <summary>The scan pair each publication was given, in order.</summary>
    public List<GenerationPair?> PublishedPrefences { get; } = [];

    /// <summary>The early scan each run was given, in order.</summary>
    public List<GenerationPair?> Scans { get; } = [];

    /// <summary>The target each publication was given, in order.</summary>
    public List<StateTarget> PublishedTargets { get; } = [];

    /// <summary>Runs inside the probe's exit witness scan, as the time a real scan takes.</summary>
    public Action? DuringPrefence { get; set; }

    /// <summary>What the probe's exit witness scan waits for, given its number from 1, for a scan that lasts while the driver goes on.</summary>
    public Func<int, Task>? PrefenceLasts { get; set; }

    /// <summary>How often the probe gave back what an earlier scan found.</summary>
    public int Kept { get; private set; }

    /// <summary>What the generation reads wait for that let an earlier scan stand.</summary>
    public Func<Task>? KeptLasts { get; set; }

    /// <summary>Clears the pending sweep field of the Off state with this id; the sweep reports it ran under one generation when set.</summary>
    public Func<string, Task>? ClearSweep { get; set; }

    public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
        inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

    public Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("run:" + target.State);
        Scans.Add(sequence?.WitnessScan);
        return inner.RunAsync(group, expected, target, sequence, cancellationToken);
    }

    public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("abandon");
        if (Abandon is { } abandon)
        {
            return Task.FromResult(abandon);
        }

        return inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);
    }

    public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        Calls.Add("resume");
        if (ResumeSettle is { } settle)
        {
            ResumeSettle = null;
            return Task.FromResult(settle);
        }

        return inner.ResumeAsync(group, sequence, cancellationToken);
    }

    public async Task<ExitPrefence?> ReadExitPrefenceAsync(string group, StateRecord copied, CancellationToken cancellationToken, ExitPrefence? kept = null)
    {
        if (kept is { } known && known.Pair == (Prefence ?? LostUnder))
        {
            Kept++;
            await (KeptLasts?.Invoke() ?? Task.CompletedTask);
            return kept;
        }

        Prefenced.Add(copied.Identity);
        DuringPrefence?.Invoke();
        if (PrefenceLasts is { } lasts)
        {
            await lasts(Prefenced.Count);
        }

        return (Prefence ?? LostUnder) is { } pair ? new ExitPrefence(pair, Clean: Prefence is not null) : null;
    }

    public async Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, GenerationPair? prefence, CancellationToken cancellationToken)
    {
        Calls.Add("publish");
        PublishedPrefences.Add(prefence);
        PublishedTargets.Add(target);
        if (Publication is { } publication)
        {
            return publication;
        }

        if (target.State == KeyMoveStates.Off)
        {
            target = target with { Set = [.. target.Set ?? [], (StateFields.DestinationSweepPending, target.Id)] };
        }

        var stopped = sequence with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(Published) };
        (await inner.RunAsync(group, StateExpectation.Holding(copied.Ep, copied.Id, 1), target, stopped, cancellationToken)).Should().Be(Published with { TransitApplied = true });
        return Settle;
    }

    public Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        Calls.Add("confirm");
        return inner.ResumeAsync(group, sequence, cancellationToken);
    }

    public async Task<bool> SweepDestinationAsync(string group, string id, Func<CancellationToken, Task> purge, LeaseFence? fence, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        Calls.Add("sweep");
        await purge(cancellationToken);
        if (ClearSweep is not { } clear)
        {
            return false;
        }

        await clear(id);
        return true;
    }
}
