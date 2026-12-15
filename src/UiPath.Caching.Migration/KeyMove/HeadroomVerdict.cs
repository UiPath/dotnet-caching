namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One evaluation of a side's memory readings.</summary>
internal readonly record struct HeadroomVerdict(string? Reason, string Detail, bool Near);
