namespace UiPath.Caching.Migration;

/// <summary>One admitted operation, counted for the stop and for the drain of its mode, and for the drain of its group's cutover when it may reach the source. The default is a call that came after the stop and counts nowhere.</summary>
internal readonly struct Admission(RouterCore core, int mode, GroupCutover? cutover = null) : IDisposable
{
    private readonly RouterCore? _core = core;
    private readonly GroupCutover? _cutover = cutover;

    public int Mode { get; } = mode;

    public Admission WithCutover(GroupCutover cutover) => new(_core!, Mode, cutover);

    public void Dispose()
    {
        _core?.Exit(Mode);
        _cutover?.EndSource();
    }
}
