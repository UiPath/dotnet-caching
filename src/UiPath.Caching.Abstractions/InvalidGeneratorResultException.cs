namespace UiPath.Caching;

internal sealed class InvalidGeneratorResultException() : InvalidOperationException("The NotModified result must come from the generator context given to this generator.");
