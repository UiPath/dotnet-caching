namespace UiPath.Caching.Migration;

/// <param name="Satisfied">The groups every router entry of the application has the cutover for.</param>
/// <param name="Blocker">Why the gate stays closed; null when the node list allows it to open.</param>
/// <param name="Required">The router entries whose acknowledgements the switch is recorded against.</param>
/// <param name="StreamReaders">With <see cref="CutoverGateEvaluator.StreamReaderWithoutRouter"/>, the stream consumer groups that no router entry accounts for.</param>
internal readonly record struct CutoverVerdict(IReadOnlySet<string> Satisfied, string? Blocker, IReadOnlyList<string> Required, IReadOnlyList<string>? StreamReaders = null);
