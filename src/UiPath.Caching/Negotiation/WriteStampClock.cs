namespace UiPath.Caching.Negotiation;

/// <summary>The offset of this node's clock to the server's, read from the server milliseconds the node list scripts already return, and the one question it answers: may a write carry a stamp.</summary>
internal sealed class WriteStampClock(TimeProvider time, TimeSpan maxAge)
{
    /// <summary>How far above the stored stamp a replay's stamp must be to win.</summary>
    internal static readonly TimeSpan Guard = TimeSpan.FromSeconds(2);

    /// <summary>The most this node's clock may be off the server's, round trip included: two nodes within it of the server are within the guard of each other.</summary>
    internal static readonly TimeSpan Cut = TimeSpan.FromTicks(Guard.Ticks / 2);

    private volatile Sample? _sample;
    private volatile bool _scriptsRefused;

    /// <summary>Whether a write made now may carry a stamp: see <see cref="Stamp"/>.</summary>
    internal bool Usable => Stamp() != 0;

    /// <summary>Whether the newest sample is within the cut, whatever its age: the clock then stands as the server's until a sample says otherwise, which a note taken during an outage relies on.</summary>
    internal bool WithinCut => _sample is { Within: true };

    /// <summary>Whether any sample was taken.</summary>
    internal bool Sampled => _sample is not null;

    /// <summary>Whether the server refused the node list scripts, which are the only source of a sample.</summary>
    internal bool ScriptsRefused => _scriptsRefused;

    /// <summary>The newest offset, server less local, in milliseconds; null before the first sample.</summary>
    internal long? OffsetMilliseconds => _sample?.Offset;

    /// <summary>The stamp of a write made now: the clock reading in Unix milliseconds, or zero when it cannot be vouched for. That is no sample, one above the cut, one older than the age limit, or a wall clock that has moved by another amount than the monotonic one since the sample, which is a step that makes the sampled offset wrong. The step counts against the cut with the sample's own uncertainty. No I/O.</summary>
    internal long Stamp()
    {
        if (_sample is not { Within: true } sample)
        {
            return 0;
        }

        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var elapsed = time.GetElapsedTime(sample.At);
        if (elapsed > maxAge)
        {
            return 0;
        }

        var step = Math.Abs(now - sample.Wall - (long)elapsed.TotalMilliseconds);
        return sample.Uncertainty + step <= Cut.TotalMilliseconds ? now : 0;
    }

    /// <summary>Whether the newest sample was taken at or after <paramref name="timestamp"/>, a reading of <see cref="TimeProvider.GetTimestamp"/>.</summary>
    internal bool SampledSince(long timestamp) => _sample is { } sample && sample.At >= timestamp;

    /// <summary>The clock reading in Unix milliseconds, vouched for or not.</summary>
    internal long Now() => time.GetUtcNow().ToUnixTimeMilliseconds();

    /// <summary>Records that the server refused scripts, so that a node that never gets a sample can say why.</summary>
    internal void NoteScriptsRefused() => _scriptsRefused = true;

    /// <summary>Takes the server milliseconds one reply carried and the local readings on either side of the call.</summary>
    internal void Observe(long serverMilliseconds, long localBefore, long localAfter)
    {
        var offset = serverMilliseconds - ((localBefore + localAfter) / 2);
        var uncertainty = Math.Abs(offset) + (Math.Max(0, localAfter - localBefore) / 2);
        _sample = new Sample(time.GetTimestamp(), localAfter, offset, uncertainty, uncertainty <= Cut.TotalMilliseconds);
    }

    private sealed record Sample(long At, long Wall, long Offset, long Uncertainty, bool Within);
}
