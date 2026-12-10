using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The pause settings of an instance move as bound from <c>KeyMove:Pause</c>, one set for the router.</summary>
internal sealed class InstanceMovePauseOptions
{
    private const string Invalid = "KeyMove:Pause is out of range: FailureLimit must be 1 or more, ResumeSoak 0 or more, and the other durations positive.";

    public int FailureLimit { get; set; } = 3;

    public TimeSpan FailureWindow { get; set; } = TimeSpan.FromHours(1);

    public TimeSpan ResumeSoak { get; set; } = TimeSpan.FromMinutes(5);

    public TimeSpan HoldAlertAfter { get; set; } = TimeSpan.FromMinutes(30);

    public TimeSpan MaxReadingAge { get; set; } = TimeSpan.FromMinutes(2);

    /// <summary>Registers the options bound from <paramref name="section"/>, checked at start and read again on reload.</summary>
    public static void Register(IServiceCollection services, IConfiguration section)
    {
        services.Configure<InstanceMovePauseOptions>(section.Bind);
        services.AddOptions<InstanceMovePauseOptions>().Validate(o => o.TryRead(out _), Invalid).ValidateOnStart();
        services.AddSingleton<IOptionsChangeTokenSource<InstanceMovePauseOptions>>(new ReloadSource(section));
    }

    /// <summary>The settings the node reads on each pass: a reload that does not validate keeps the last valid ones.</summary>
    public static Func<InstanceMovePauseSettings> Reader(IOptionsMonitor<InstanceMovePauseOptions> options)
    {
        var good = new InstanceMovePauseSettings();
        var gate = new Lock();
        return () =>
        {
            // Read and kept under one lock, so a group loop that read older options cannot store them over the snapshot of a newer one.
            lock (gate)
            {
                try
                {
                    if (options.CurrentValue.TryRead(out var settings))
                    {
                        good = settings;
                    }
                }
                catch (Exception ex) when (ex is OptionsValidationException or InvalidOperationException)
                {
                    // A refused reload keeps the last valid settings.
                }

                return good;
            }
        };
    }

    internal bool TryRead(out InstanceMovePauseSettings settings)
    {
        try
        {
            settings = new InstanceMovePauseSettings(FailureLimit, FailureWindow, ResumeSoak, HoldAlertAfter, MaxReadingAge);
            return true;
        }
        catch (ArgumentOutOfRangeException)
        {
            settings = null!;
            return false;
        }
    }

    // A reload of the section makes the options monitor read the settings again.
    private sealed class ReloadSource(IConfiguration section) : IOptionsChangeTokenSource<InstanceMovePauseOptions>
    {
        public string Name => Options.DefaultName;

        public IChangeToken GetChangeToken() => section.GetReloadToken();
    }
}
