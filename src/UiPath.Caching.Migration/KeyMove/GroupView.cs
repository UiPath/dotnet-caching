namespace UiPath.Caching.Migration.KeyMove;

internal sealed record GroupView(
    GroupRegistration Registration,
    StateAnswer Answer,
    StateRecord? State,
    bool RecordFound,
    bool EverPresent,
    ActedState? LastKnown,
    ControlSample? Sample,
    string? Conflict,
    TimeSpan? SinceRead,
    TimeSpan? DurZeroFor,
    TimeSpan SinceStart,
    bool DstReadFailed = false,
    bool SampleKnown = false,
    TimeSpan? SampleDurZeroFor = null,
    bool DstSampleFailed = false,
    string? SrcReadAlert = null,
    bool SrcRetired = false,
    bool SampleIsFinishedFormatMove = false,
    long Reads = 0,
    long SampledReads = 0,
    string? Released = null);
