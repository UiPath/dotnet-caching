using Microsoft.Extensions.Options;

namespace UiPath.Caching.Migration;

/// <summary>An options monitor that keeps the last value that validated, so a bad reload changes nothing.</summary>
internal sealed class LastGoodOptions : IOptionsMonitor<KeyMoveMoverOptions>
{
    private readonly IOptionsMonitor<KeyMoveMoverOptions> _inner;
    private readonly Lock _gate = new();
    private KeyMoveMoverOptions? _good;

    private LastGoodOptions(IOptionsMonitor<KeyMoveMoverOptions> inner) => _inner = inner;

    public KeyMoveMoverOptions CurrentValue
    {
        get
        {
            // Read and kept under one lock, so a reader that read older options cannot store them over the snapshot of a newer one.
            if (!_gate.TryEnter())
            {
                Contended?.Invoke();
                _gate.Enter();
            }

            try
            {
                return _good = _inner.CurrentValue;
            }
            catch (Exception ex) when (ex is OptionsValidationException or InvalidOperationException)
            {
                return _good ??= new KeyMoveMoverOptions();
            }
            finally
            {
                _gate.Exit();
            }
        }
    }

    /// <summary>Test seam: signals when a reader has to wait for the current read to finish.</summary>
    internal Action? Contended { get; set; }

    /// <summary>Wraps <paramref name="options"/>; one that is already wrapped is returned as it is.</summary>
    public static LastGoodOptions Over(IOptionsMonitor<KeyMoveMoverOptions> options) =>
        options as LastGoodOptions ?? new LastGoodOptions(options ?? throw new ArgumentNullException(nameof(options)));

    public KeyMoveMoverOptions Get(string? name) => CurrentValue;

    public IDisposable? OnChange(Action<KeyMoveMoverOptions, string?> listener) => _inner.OnChange(listener);
}
