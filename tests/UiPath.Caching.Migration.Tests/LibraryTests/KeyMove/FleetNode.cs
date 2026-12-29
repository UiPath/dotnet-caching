namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

internal sealed class FleetNode(string name)
{
    public bool FormatSettled { get; set; } = true;

    public string Name { get; } = name;

    public int? Fl { get; set; } = 5;

    public bool Km { get; set; } = true;

    public bool Readers { get; set; } = true;

    public bool Binding { get; set; } = true;

    public bool Cutover { get; set; } = true;

    public bool Kmg { get; set; } = true;

    public string? Ca { get; set; } = "a";

    public bool Acks { get; set; } = true;

    public int Pi { get; set; }

    public bool Byp { get; set; }

    public bool InstanceClaim { get; set; } = true;

    public bool SimpleEvidence { get; set; } = true;

    public bool Recycles { get; set; }

    public TimeSpan Age { get; set; }
}
