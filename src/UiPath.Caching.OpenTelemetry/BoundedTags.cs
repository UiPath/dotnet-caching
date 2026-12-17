using System.Collections.Frozen;

namespace UiPath.Caching.OpenTelemetry;

/// <summary>The (event, key) pairs whose values come from a small fixed set, so they may be metric dimensions; every other property reaches the span only.</summary>
internal static class BoundedTags
{
    private const string StackKey = "CachingStack";
    private const string CacheName = "cache.name";
    private const string Reason = "reason";
    private const string Source = "source";
    private const string Kind = "kind";
    private const string Profile = "profile";
    private const string Topic = "TopicName";
    private const string TopicKey = "TopicKey";
    private const string Contended = "contended";
    private const string Operation = "operation";
    private const string ExceptionTypeKey = "ExceptionType";
    private const string ExceptionTypeProperty = "exceptionType";
    private const string FailureType = "FailureType";
    private const string TransportReasonKey = "Reason";
    private const string Stage = "stage";
    private const string From = "From";
    private const string To = "To";
    private const string Outcome = "outcome";
    private const string Announced = "announced";
    private const string Connected = "connected";
    private const string MaintenanceSource = "Source";
    private const string IsReplica = "IsReplica";
    private const string ExceptionTypeTag = "exception_type";

    private const string BackgroundWriteFailed = "uipath.caching.background_write.failed";
    private const string DoorbellMissed = "uipath.caching.topic.doorbell_missed";
    private const string DoorbellRecovered = "uipath.caching.topic.doorbell_recovered";
    private const string InvalidEvent = "Caching.RedisStreamSubjectWriter.DispatchEventsAsync.InvalidEvent";
    private const string UndecodableEvent = "Caching.RedisStreamSubjectWriter.DispatchEventsAsync.UndecodableEvent";
    private const string EventReceived = "Caching.RedisStreamSubjectWriter.DispatchEventsAsync.EventReceived";
    private const string TransportChanged = "Caching.Stats.TransportChanged";
    private const string FactoryTimedOut = "uipath.caching.factory.timed_out";
    private const string RefreshMetadataFailed = "Caching.MemoryCacheSetter.RefreshMetadata.Failed";
    private const string NotModified = "uipath.caching.conditional_refresh.not_modified";
    private const string FailSafeBackground = "uipath.caching.fail_safe.background";
    private const string FailSafeServed = "uipath.caching.fail_safe.served";
    private const string StaleRead = "uipath.caching.fail_safe.stale_read";
    private const string TopicInvalidation = "uipath.caching.batch.topic_invalidation";
    private const string PeerRefreshDropped = "uipath.caching.peer_refresh.dropped";
    private const string ConnectionRestored = "Redis.ConnectionRestored";
    private const string ConnectionFailed = "Redis.ConnectionFailed";
    private const string MaintenanceHandoff = "Redis.MaintenanceHandoff";
    private const string Reauthentication = "Redis.Reauthentication";
    private const string EvaluateConnected = "Redis.EvaluateConnected";
    private const string StateReadFailed = "Redis.StateReadFailed";
    private const string StaleEndpointScanDisabled = "Redis.StaleEndpointScanDisabled";
    private const string InternalError = "Redis.InternalError";
    private const string Maintenance = "Redis.Maintenance";
    private const string LockAcquired = "uipath.caching.distributedlock.acquired";
    private const string LockTimeout = "uipath.caching.distributedlock.timeout";
    private const string LockUnavailable = "uipath.caching.distributedlock.unavailable";
    private const string RehydrateTriggered = "uipath.caching.rehydrate.triggered";
    private const string RehydrateSucceeded = "uipath.caching.rehydrate.succeeded";
    private const string RehydrateAdopted = "uipath.caching.rehydrate.adopted";
    private const string RehydrateFailed = "uipath.caching.rehydrate.failed";
    private const string RehydrateDeduped = "uipath.caching.rehydrate.deduped";
    private const string RehydrateTimedOut = "uipath.caching.rehydrate.timed_out";
    private const string RehydrateAdoptReadFailed = "uipath.caching.rehydrate.adopt_read_failed";

    private static readonly FrozenSet<(string Event, string Key)> Allowed = new (string, string)[]
    {
        (BackgroundWriteFailed, CacheName),
        (BackgroundWriteFailed, Stage),
        (DoorbellMissed, Topic),
        (DoorbellRecovered, Topic),
        (InvalidEvent, TopicKey),
        (UndecodableEvent, TopicKey),
        (EventReceived, TopicKey),
        (TransportChanged, Topic),
        (TransportChanged, From),
        (TransportChanged, To),
        (TransportChanged, TransportReasonKey),
        (FactoryTimedOut, CacheName),
        (FactoryTimedOut, Source),
        (RefreshMetadataFailed, TopicKey),
        (NotModified, CacheName),
        (NotModified, Kind),
        (FailSafeBackground, CacheName),
        (FailSafeBackground, Outcome),
        (FailSafeServed, CacheName),
        (FailSafeServed, Reason),
        (FailSafeServed, Source),
        (StaleRead, CacheName),
        (StaleRead, Source),
        (TopicInvalidation, CacheName),
        (TopicInvalidation, Announced),
        (PeerRefreshDropped, CacheName),
        (PeerRefreshDropped, Reason),
        (ConnectionRestored, FailureType),
        (ConnectionRestored, ExceptionTypeKey),
        (ConnectionFailed, FailureType),
        (ConnectionFailed, ExceptionTypeKey),
        (MaintenanceHandoff, FailureType),
        (MaintenanceHandoff, ExceptionTypeKey),
        (Reauthentication, FailureType),
        (Reauthentication, ExceptionTypeKey),
        (EvaluateConnected, Connected),
        (StateReadFailed, ExceptionTypeProperty),
        (StaleEndpointScanDisabled, TransportReasonKey),
        (InternalError, ExceptionTypeKey),
        (Maintenance, MaintenanceSource),
        (Maintenance, IsReplica),
        (LockAcquired, Contended),
        (LockTimeout, Contended),
        (LockUnavailable, Contended),
        (RehydrateTriggered, CacheName),
        (RehydrateTriggered, Kind),
        (RehydrateTriggered, Profile),
        (RehydrateSucceeded, CacheName),
        (RehydrateSucceeded, Kind),
        (RehydrateSucceeded, Profile),
        (RehydrateAdopted, CacheName),
        (RehydrateAdopted, Kind),
        (RehydrateAdopted, Profile),
        (RehydrateFailed, CacheName),
        (RehydrateFailed, Kind),
        (RehydrateFailed, Profile),
        (RehydrateFailed, ExceptionTypeTag),
        (RehydrateDeduped, CacheName),
        (RehydrateDeduped, Kind),
        (RehydrateDeduped, Profile),
        (RehydrateDeduped, Reason),
        (RehydrateTimedOut, CacheName),
        (RehydrateTimedOut, Kind),
        (RehydrateTimedOut, Profile),
        (RehydrateAdoptReadFailed, CacheName),
        (RehydrateAdoptReadFailed, Kind),
        (RehydrateAdoptReadFailed, Profile),
        (RehydrateAdoptReadFailed, Reason),
    }.ToFrozenSet();

    private static readonly FrozenSet<string> ExceptionKeys = new[] { Operation, Contended }.ToFrozenSet();

    /// <summary>Whether <paramref name="key"/> of <paramref name="eventName"/> may be a counter tag: the stack name always, the rest by pair.</summary>
    internal static bool IsAllowed(string eventName, string key) =>
        key == StackKey || Allowed.Contains((eventName, key));

    /// <summary>Whether <paramref name="key"/> of an exception may be a counter tag: the stack name, the operation and whether the lock was contended.</summary>
    internal static bool IsAllowedForException(string key) =>
        key == StackKey || ExceptionKeys.Contains(key);
}
