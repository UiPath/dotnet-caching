namespace UiPath.Caching.Config;

/// <summary>Validates <see cref="CacheOptions.KeyCasing"/> and seeds <see cref="CacheKey.DefaultCasing"/> from it. It runs as options validation, not PostConfigure, so it sees the final value: a later post-configure would leave the process-global default at the first seeded one.</summary>
internal sealed class CacheKeyCasingSeeder : IValidateOptions<CacheOptions>
{
    public ValidateOptionsResult Validate(string? name, CacheOptions options)
    {
        if (name is not null && name != Options.DefaultName)
        {
            return ValidateOptionsResult.Skip;
        }

        if (options.KeyCasing is not (CacheKeyCasing.Insensitive or CacheKeyCasing.Sensitive))
        {
            return ValidateOptionsResult.Fail(
                $"CacheOptions.KeyCasing has the unsupported value {(int)options.KeyCasing}. Use {nameof(CacheKeyCasing.Insensitive)} or {nameof(CacheKeyCasing.Sensitive)}.");
        }

        CacheKey.DefaultCasing = options.KeyCasing;
        return ValidateOptionsResult.Success;
    }
}
