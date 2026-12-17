namespace UiPath.Caching.Migration;

/// <summary><c>as=&lt;id&gt;</c>: the application's own source identity, formed as the library forms its node id (the source URI, lowercased), so the cutover gate can tell that the library advertisement and the stream consumer group of this application's node belong to this router.</summary>
internal sealed class ApplicationTokens(string? source) : IAdvertisementTokens
{
    public static string For(Uri source) => source.ToString().ToLowerInvariant();

    public void AddTo(List<string> tokens)
    {
        if (!string.IsNullOrWhiteSpace(source))
        {
            tokens.Add(RouterAdvertisement.ApplicationSourcePrefix + Uri.EscapeDataString(source));
        }
    }
}
