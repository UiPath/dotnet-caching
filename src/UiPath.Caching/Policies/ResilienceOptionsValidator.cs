namespace UiPath.Caching.Policies;

/// <summary>Holds the settings of the built-in pipeline to the ranges the Polly package accepts, so a section is valid for both or for neither.</summary>
internal sealed class ResilienceOptionsValidator : IValidateOptions<ResilienceOptions>
{
    private static readonly TimeSpan ShortestTimeout = TimeSpan.FromMilliseconds(10);
    private static readonly TimeSpan ShortestBreak = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan Longest = TimeSpan.FromDays(1);

    public ValidateOptionsResult Validate(string? name, ResilienceOptions options)
    {
        if (!options.Enabled)
        {
            return ValidateOptionsResult.Success;
        }

        List<string> failures = [];
        if (options.RequestTimeout is { } timeout && timeout > TimeSpan.Zero && IsOutside(timeout, ShortestTimeout))
        {
            failures.Add($"{nameof(ResilienceOptions.RequestTimeout)} is {timeout}. Set it between {ShortestTimeout} and {Longest}, or to zero for no timeout.");
        }

        var breaks = options.DurationOfBreak > TimeSpan.Zero && options.ExceptionsAllowedBeforeBreaking > 1;
        if (breaks && IsOutside(options.DurationOfBreak, ShortestBreak))
        {
            failures.Add($"{nameof(ResilienceOptions.DurationOfBreak)} is {options.DurationOfBreak}. Set it between {ShortestBreak} and {Longest}, or to zero for no circuit breaker.");
        }

        return failures.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(failures);
    }

    private static bool IsOutside(TimeSpan value, TimeSpan shortest) => value < shortest || value > Longest;
}
