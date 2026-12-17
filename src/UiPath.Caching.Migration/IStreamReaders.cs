namespace UiPath.Caching.Migration;

/// <summary>The nodes of the application that read its streams, whether they advertise or not, for the cutover gate. They are listed on their own cadence, so the gate reads the last listing and never waits for one.</summary>
internal interface IStreamReaders
{
    /// <summary>Raised when a listing changed the groups, or ended one that <see cref="ListKeys"/> asked for.</summary>
    event Action? Changed;

    /// <summary>The last listing that succeeded; null before the first. A listing that fails leaves it as it is, and the gate rejects it once it is too old.</summary>
    StreamReaderView? View { get; }

    /// <summary>The longest a list of stream keys may stand for the application's streams: the gate takes a listing whose keys are older as no listing.</summary>
    TimeSpan MaxKeyAge { get; }

    /// <summary>Tells the listing the identities a live router entry accounts for, compared without case, as the gate last read them: <paramref name="own"/> by an entry of the application, which is what counts on a stream that is the application's own (<see cref="StreamKey.Own"/>), and <paramref name="any"/> by an entry of any application, for the other streams. A group of one costs no lookup: it is listed as read at that moment.</summary>
    void Account(HashSet<string> own, HashSet<string> any);

    /// <summary>Asks for the stream keys to be listed again at once, as the gate does before it records a switch, and numbers the request: a view whose <see cref="StreamReaderView.KeysRequest"/> is at least that number was listed after it.</summary>
    long ListKeys();

    /// <summary>Lists until cancelled.</summary>
    Task RunAsync(CancellationToken cancellationToken);
}
