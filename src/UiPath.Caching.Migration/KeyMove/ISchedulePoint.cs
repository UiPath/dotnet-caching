namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Called before each Redis command of a promoter, mover, writer, clear or group monitor poll; a test harness reorders them, production does nothing.</summary>
internal interface ISchedulePoint
{
    ValueTask AtAsync(SchedulePointStep step);
}
