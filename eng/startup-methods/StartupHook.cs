using System.Diagnostics.CodeAnalysis;
using StartupMethods;

/// <summary>Loaded with DOTNET_STARTUP_HOOKS: records the library methods the host compiles, in order, and writes them when the process exits.</summary>
[SuppressMessage("Major Code Smell", "S3903:Types should be defined in named namespaces", Justification = "The runtime finds a startup hook only as a type named StartupHook outside any namespace.")]
internal static class StartupHook
{
    private const string OutputVariable = "STARTUP_METHODS_OUT";
    private const string StopVariable = "STARTUP_METHODS_STOP";
    private const string DisableSwitch = "UiPath.Caching.DisableStartupPrecompile";

    public static void Initialize()
    {
        var output = Environment.GetEnvironmentVariable(OutputVariable) ?? throw new InvalidOperationException(OutputVariable + " is not set.");
        AppContext.SetSwitch(DisableSwitch, true);
        var listener = new JitListener(Environment.GetEnvironmentVariable(StopVariable));
        AppDomain.CurrentDomain.ProcessExit += (_, _) => File.WriteAllLines(output, listener.Names);
    }
}
