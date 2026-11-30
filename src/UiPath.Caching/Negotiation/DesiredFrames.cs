namespace UiPath.Caching.Negotiation;

/// <summary>The advertised tokens needed to write entry frames.</summary>
internal sealed record DesiredFrames(IReadOnlyList<string> Tokens);
