namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

internal readonly record struct CapResult(long Code, string? Token, bool DestinationExists, string? Gate, long Tcap, string? Marker = null);
