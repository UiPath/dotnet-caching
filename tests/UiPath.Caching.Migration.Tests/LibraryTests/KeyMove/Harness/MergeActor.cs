namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

// A field merge on a hash while returning. The specified protocol fails the merge closed. The HolderRule fault instead merges on the side holding the key and deletes the other copy.
internal sealed record MergeActor(string Name, int Node, int Key, string Field, string Value) : Actor(Name, Node)
{
    private const string Control = ShardStore.ControlKey;

    public int Pc { get; init; }

    public Identity? Unit { get; init; }

    public bool OnN { get; init; }

    public bool OnL { get; init; }

    public override int Choices(World w) => Done ? 0 : 1;

    public override Actor Step(World w, int choice)
    {
        var spec = w.Config.Keys[Key];
        var faults = w.Config.Faults;
        var self = Unit is null ? this with { Unit = w.Nodes[Node] } : this;
        if (!faults.HolderRule)
        {
            self.Note(w, "is refused: merge_blocked");
            return self with { Done = true };
        }

        switch (self.Pc)
        {
            case 0:
                return self with { Pc = 1, OnN = w.N.Exists(spec.N) };
            case 1:
                return self with { Pc = 2, OnL = w.L.Exists(spec.L) };
            case 2:
            {
                var onN = self.OnN;
                var shard = onN ? w.N : w.L;
                var key = onN ? spec.N : spec.L;
                ModelScripts.HSetC(shard, w.Now, key, Control, self.Unit!.Id, false, -1, null, null, 0, null, null, 0, [new(Field, Value)], faults);
                self.Note(w, $"merges {Field} on the {(onN ? "N" : "L")} side");
                return self with { Pc = 3 };
            }

            default:
            {
                var other = self.OnN ? w.L : w.N;
                var key = self.OnN ? spec.L : spec.N;
                ModelScripts.SrcDel(other, key, Control, self.Unit!.Id, faults);
                return self with { Done = true };
            }
        }
    }
}
