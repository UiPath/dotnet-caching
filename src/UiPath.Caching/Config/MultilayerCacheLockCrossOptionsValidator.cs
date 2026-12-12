namespace UiPath.Caching.Config;

internal sealed class MultilayerCacheLockCrossOptionsValidator<TOptions>(IOptions<CacheOptions> cacheOptions) : IValidateOptions<TOptions>
    where TOptions : class, IMultilayerCacheOptions
{
    private readonly CacheOptions _cacheOptions = cacheOptions.Value;

    public ValidateOptionsResult Validate(string? name, TOptions options) =>
        LockSettingsValidator.ValidateCross(
            scope: string.Empty,
            _cacheOptions.DistributedLockPollInterval,
            options.DistributedLockTimeout);
}
