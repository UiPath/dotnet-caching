using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>Given to the router's stack before the router exists; closed until the router's cutover is attached.</summary>
internal sealed class CutoverFormatGate : IFormatWriteGate
{
    private volatile CutoverCoordinator? _cutovers;

    public void Attach(CutoverCoordinator cutovers) => _cutovers = cutovers;

    public string? Hold() => _cutovers is { } cutovers ? cutovers.Hold() : "router_not_ready";
}
