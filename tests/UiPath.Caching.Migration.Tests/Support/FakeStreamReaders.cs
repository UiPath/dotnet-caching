namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>The listing of live consumer groups the cutover gate is shown; <see cref="Read"/> makes one, as the reader's own loop does, and a listing that fails is one that is not made.</summary>
internal sealed class FakeStreamReaders(TimeProvider clock) : IStreamReaders
{
    private readonly TaskCompletionSource _running = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public event Action? Changed;

    public List<string> Groups { get; } = [];

    /// <summary>How long before a listing a group was last read; a group that is not here is read as the listing is made.</summary>
    public Dictionary<string, TimeSpan> SinceRead { get; } = [];

    public StreamReaderView? View { get; private set; }

    /// <summary>The groups that read a stream of the application's own; the others read streams that may be anyone's.</summary>
    public HashSet<string> Own { get; } = [];

    public TimeSpan MaxKeyAge { get; set; } = TimeSpan.MaxValue;

    /// <summary>The identities the gate last said a live router entry of any application accounts for.</summary>
    public HashSet<string>? Accounted { get; private set; }

    /// <summary>The identities the gate last said a live router entry of the application accounts for.</summary>
    public HashSet<string>? AccountedOwn { get; private set; }

    /// <summary>Completes once the coordinator started the listing loop.</summary>
    public Task Running => _running.Task;

    /// <summary>How many times the gate asked for the stream keys to be listed again.</summary>
    public long KeyRequests { get; private set; }

    public long ListKeys() => ++KeyRequests;

    public void Account(HashSet<string> own, HashSet<string> any)
    {
        AccountedOwn = own;
        Accounted = any;
    }

    /// <summary>A listing that succeeds now; it lists the stream keys too, so it answers every request made so far. With <paramref name="keysAt"/> the listing of its keys began then, and with <paramref name="answers"/> it began before any later request.</summary>
    public void Read(long? keysAt = null, long? answers = null)
    {
        var now = clock.GetTimestamp();
        var reads = Groups.ToDictionary(group => group, group => SinceRead.GetValueOrDefault(group));
        View = new StreamReaderView([.. Groups], now, keysAt ?? now, answers ?? KeyRequests, reads, reads.Where(read => Own.Contains(read.Key)).ToDictionary());
        Changed?.Invoke();
    }

    public Task RunAsync(CancellationToken cancellationToken)
    {
        _running.TrySetResult();
        return Task.CompletedTask;
    }
}
