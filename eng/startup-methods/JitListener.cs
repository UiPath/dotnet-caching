using System.Collections.Concurrent;
using System.Diagnostics.Tracing;
using System.Globalization;

namespace StartupMethods;

/// <summary>Collects "thread, Type::Method" for each non-generic method of the library that the JIT compiles, until the stop method compiles.</summary>
internal sealed class JitListener(string? stop) : EventListener
{
    private const string RuntimeSource = "Microsoft-Windows-DotNETRuntime";
    private const string MethodLoadV1 = "MethodLoadVerbose_V1";
    private const string MethodLoadV2 = "MethodLoadVerbose_V2";
    private const string NamespacePayload = "MethodNamespace";
    private const string NamePayload = "MethodName";
    private const string FlagsPayload = "MethodFlags";
    private const long JitKeyword = 0x10;
    private const uint GenericFlag = 0x2;
    private const string Prefix = "UiPath.Caching";
    private static readonly string[] Libraries = ["UiPath.Caching", "UiPath.Caching.Abstractions"];

    private readonly string? _stop = stop;
    private readonly Dictionary<string, bool> _libraryTypes = [];
    private bool _stopped;

    public ConcurrentQueue<string> Names { get; } = new();

    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource.Name == RuntimeSource)
        {
            EnableEvents(eventSource, EventLevel.Verbose, (EventKeywords)JitKeyword);
        }
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (_stopped || eventData.EventName is not (MethodLoadV1 or MethodLoadV2) || eventData.Payload is null || eventData.PayloadNames is null)
        {
            return;
        }

        var type = (string)eventData.Payload[eventData.PayloadNames.IndexOf(NamespacePayload)]!;
        var name = type + "::" + eventData.Payload[eventData.PayloadNames.IndexOf(NamePayload)];
        if (_stop is not null && name.EndsWith(_stop, StringComparison.Ordinal))
        {
            _stopped = true;
            return;
        }

        var flags = Convert.ToUInt32(eventData.Payload[eventData.PayloadNames.IndexOf(FlagsPayload)], CultureInfo.InvariantCulture);
        if ((flags & GenericFlag) == 0 && type.StartsWith(Prefix, StringComparison.Ordinal) && IsLibraryType(type))
        {
            Names.Enqueue(eventData.OSThreadId + "\t" + name);
        }
    }

    // Other assemblies share the name prefix; the list holds only the types the library can resolve.
    private bool IsLibraryType(string type)
    {
        if (!_libraryTypes.TryGetValue(type, out var known))
        {
            known = AppDomain.CurrentDomain.GetAssemblies().Any(a => Libraries.Contains(a.GetName().Name) && a.GetType(type) is not null);
            _libraryTypes[type] = known;
        }

        return known;
    }
}
