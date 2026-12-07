namespace UiPath.Caching.KeyMove;

/// <summary>One evaluation of a side's memory readings.</summary>
/// <param name="Reason">Null while the copy may go on, else why it pauses.</param>
/// <param name="Near">The copy may go on, but a primary is within one reserve of the pause: the reading stands for no time.</param>
internal readonly record struct HeadroomVerdict(string? Reason, string Detail, bool Near);
