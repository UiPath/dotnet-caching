using System.Globalization;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Random loads, removals, writes, merges and refreshes of one key on a few nodes. Generated values are stored late, undos land late, and events are published and heard late. Once everything has ended, the store and every node must hold nothing or the current value.</summary>
internal sealed class FillRaceModel
{
    private readonly FillRaceNode[] _nodes;
    private readonly bool _writes;
    private Random _random = new(0);
    private int _database;
    private int _refreshes;
    private List<string> _trace = [];

    public FillRaceModel(FillRaceNode[] nodes, bool writes = true)
    {
        _nodes = nodes;
        _writes = writes;
        for (var i = 0; i < nodes.Length; i++)
        {
            nodes[i].Join(i);
        }
    }

    /// <summary>The runs that ended with an old value somewhere.</summary>
    public int Stale { get; private set; }

    /// <summary>The steps of the shortest of them.</summary>
    public string Shortest { get; private set; } = string.Empty;

    /// <summary>The runs with more undos than the removals and refreshes of the application times the fills that can be in flight. A refresh counts, since a load it overlaps gives way to it.</summary>
    public int Chains { get; private set; }

    public long Undos { get; private set; }

    public long Removals { get; private set; }

    public async Task RunAsync(int runs, int steps, int seed)
    {
        for (var run = 0; run < runs; run++)
        {
            _random = new Random(seed + run);
            _trace = [];
            (_database, _refreshes) = (0, 0);
            await RunOnceAsync($"k{seed}-{run}", steps);
        }
    }

    private static string Value(int version) => version.ToString(CultureInfo.InvariantCulture);

    private async Task RunOnceAsync(string key, int steps)
    {
        var (undos, removals) = (_nodes.Sum(node => node.Undos), 0);
        for (var step = 0; step < steps; step++)
        {
            removals += await StepAsync(key, _nodes[_random.Next(_nodes.Length)]) ? 1 : 0;
        }

        while (_nodes.Any(node => node.Busy))
        {
            foreach (var node in _nodes)
            {
                await EndAsync(node);
            }

            await Task.Yield();
        }

        undos = _nodes.Sum(node => node.Undos) - undos;
        Undos += undos;
        Removals += removals;
        Chains += undos > (removals + _refreshes) * _nodes.Length * FillRaceNode.Slots ? 1 : 0;
        if (await IsStaleAsync(key))
        {
            Stale++;
            var trace = string.Join("; ", _trace);
            Shortest = Shortest.Length == 0 || trace.Length < Shortest.Length ? trace : Shortest;
        }
    }

    /// <summary>One step that the node can take now, or none; true for a removal by the application.</summary>
    private async Task<bool> StepAsync(string key, FillRaceNode node)
    {
        var slot = _random.Next(FillRaceNode.Slots);
        switch (_random.Next(10))
        {
            case 0 or 1 when node.CanLoad(slot):
                await node.LoadAsync(key, slot, () => Value(_database));
                Note(node, $"loads {_database} ({slot})");
                break;
            case 2 when node.CanStore(slot):
                var held = _random.Next(2) == 0;
                await node.StoreAsync(slot, held);
                Note(node, $"{(held ? "sends" : "stores")} ({slot})");
                break;
            case 3 when node.Commands > 0:
                Note(node, $"lands {await node.LandAsync(_random.Next(node.Commands))}");
                break;
            case 4 when !node.Locked:
                _database++;
                await node.OwnAsync(() => node.RemoveAsync(key));
                Note(node, $"removes for {_database}");
                return true;
            case 5 when !node.Locked && _writes:
                _database++;
                await node.OwnAsync(() => node.WriteAsync(key, Value(_database), _random.Next(2) == 0));
                Note(node, $"writes {_database}");
                break;
            case 8 when !node.Locked && _writes && node.Merges:
                await node.OwnAsync(() => node.MergeAsync(key));
                Note(node, "merges");
                break;
            case 8 or 9 when !node.Locked:
                _refreshes++;
                await node.OwnAsync(() => node.RefreshAsync(key));
                Note(node, "refreshes");
                break;
            case 6 when node.Unpublished > 0:
                node.Publish(_random.Next(node.Unpublished), _nodes);
                Note(node, "publishes");
                break;
            case 7 when node.Unheard > 0:
                await node.HearAsync();
                Note(node, "hears");
                break;
        }

        return false;
    }

    private async Task EndAsync(FillRaceNode node)
    {
        for (var slot = 0; slot < FillRaceNode.Slots; slot++)
        {
            if (node.CanStore(slot))
            {
                await node.StoreAsync(slot, hold: false);
                Note(node, $"stores ({slot})");
            }
        }

        while (node.Commands > 0)
        {
            Note(node, $"lands {await node.LandAsync(0)}");
        }

        while (node.Unpublished > 0)
        {
            node.Publish(0, _nodes);
            Note(node, "publishes");
        }

        while (node.Unheard > 0)
        {
            await node.HearAsync();
            Note(node, "hears");
        }

        await node.SettledAsync();
    }

    private async Task<bool> IsStaleAsync(string key)
    {
        var current = Value(_database);
        if (_nodes[0].Stored(key) is { } stored && stored != current)
        {
            _trace.Add($"the store ends with {stored} for {current}");
            return true;
        }

        foreach (var node in _nodes)
        {
            var read = await node.ReadAsync(key);
            for (var i = 0; i < 1_000_000 && read is not null && read != current; i++)
            {
                await Task.Yield();
                read = await node.ReadAsync(key);
            }

            if (read is not null && read != current)
            {
                Note(node, $"ends with {read} for {current}");
                return true;
            }
        }

        return false;
    }

    private void Note(FillRaceNode node, string what) => _trace.Add($"{node.Index} {what}");
}
