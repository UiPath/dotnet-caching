namespace UiPath.Caching.Migration;

/// <summary>One admitted operation, counted for the stop and for the drain of its mode, and for the drain of its group's cutover when it may reach the source.</summary>
internal readonly struct Admission : IDisposable
{
    private readonly RouterCore _core;
    private readonly GroupCutover? _cutover;

    public Admission(RouterCore core, int mode, GroupCutover? cutover = null)
    {
        _core = core;
        Mode = mode;
        _cutover = cutover;
    }

    public int Mode { get; }

    public Admission WithCutover(GroupCutover cutover) => new(_core, Mode, cutover);

    public void Dispose()
    {
        _core.Exit(Mode);
        _cutover?.EndSource();
    }
}
