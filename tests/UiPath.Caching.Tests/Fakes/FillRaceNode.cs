using System.Collections.Concurrent;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>One node of a <see cref="FillRaceModel"/>: its loads, the commands it has sent that have not landed, and the events that have not left or reached it.</summary>
internal abstract class FillRaceNode
{
    /// <summary>The loads a node runs at once. The last one stores as <see cref="LoadAsync(string, int, Func{CancellationToken, Task{string}})"/> decides, which may be a batch that stores with no check.</summary>
    public const int Slots = 3;

    private readonly Load?[] _loads = new Load?[Slots];
    private readonly ConcurrentQueue<Action> _inbox = new();
    private readonly Lock _gate = new();
    private readonly List<(object Event, List<Action<FillRaceNode>> Deliveries)> _outbox = [];
    private readonly List<Command> _commands = [];
    private bool _own;
    private bool _hold;
    private int _undos;
    private Load? _storing;

    public int Index { get; private set; }

    /// <summary>The undos whose command was sent.</summary>
    public int Undos => Volatile.Read(ref _undos);

    public int Commands
    {
        get
        {
            lock (_gate)
            {
                return _commands.Count;
            }
        }
    }

    public int Unpublished
    {
        get
        {
            lock (_gate)
            {
                return _outbox.Count;
            }
        }
    }

    public int Unheard => _inbox.Count;

    /// <summary>A command that has not landed holds the turn of the key, so nothing else of this node can use the key.</summary>
    public bool Locked
    {
        get
        {
            lock (_gate)
            {
                return _commands.Exists(static command => command.Locks);
            }
        }
    }

    public bool Busy => Commands > 0 || Unpublished > 0 || Unheard > 0 || Array.Exists(_loads, static load => load is not null) || Undoing > 0;

    /// <summary>Whether a value has parts, of which <see cref="MergeAsync"/> writes one that no load writes.</summary>
    public virtual bool Merges => false;

    protected static CancellationToken Ct => TestContext.Current.CancellationToken;

    protected virtual bool LastSlotOverwrites => false;

    /// <summary>The undos that wait or run, and whether one of them waits for the key.</summary>
    protected abstract int Undoing { get; }

    protected abstract bool UndoWaits { get; }

    public void Join(int index) => Index = index;

    public bool CanLoad(int slot) => _loads[slot] is null && !Locked;

    public bool CanStore(int slot) => _loads[slot] is { Sent: false } load && load.Entered && (!load.Locks || !Locked);

    /// <summary>Starts a load, whose generator reads the database and then waits. One that joined a load of the node ends with that.</summary>
    public async Task LoadAsync(string key, int slot, Func<string> database)
    {
        var load = new Load(slot != Slots - 1 || !LastSlotOverwrites);
        _loads[slot] = load;
        load.Task = LoadAsync(key, slot, async _ =>
        {
            var value = database();
            load.Enter();
            await load.Made.Task;
            return value;
        });
        for (var i = 0; i < 200 && !load.Entered && !load.Task.IsCompleted; i++)
        {
            await Task.Yield();
        }

        Reap();
    }

    /// <summary>Lets the generator end; the store goes out and, when told to, waits for <see cref="LandAsync"/>.</summary>
    public async Task StoreAsync(int slot, bool hold)
    {
        var load = _loads[slot]!;
        load.Sent = true;
        (_hold, _storing) = (hold, load);
        var before = Commands;
        load.Made.SetResult();
        await UntilAsync(() => Commands > before || load.Task.IsCompleted);
        (_hold, _storing) = (false, null);
        Reap();
        await SettledAsync();
    }

    public async Task<string> LandAsync(int index)
    {
        Command command;
        lock (_gate)
        {
            command = _commands[index];
            _commands.RemoveAt(index);
        }

        command.Landing.SetResult();
        if (command.Load is { } load)
        {
            await UntilAsync(() => load.Task.IsCompleted);
        }

        Reap();
        await SettledAsync();
        return command.Load is null ? "undo" : "store";
    }

    /// <summary>A write or removal of the application on this node, whose command lands at once.</summary>
    public async Task OwnAsync(Func<Task> change)
    {
        _own = true;
        await change();
        _own = false;
        await SettledAsync();
    }

    /// <summary>Told each event by the bus, once for each node it goes to.</summary>
    public void Published(object @event, Action<FillRaceNode> deliver)
    {
        lock (_gate)
        {
            var index = _outbox.FindIndex(entry => ReferenceEquals(entry.Event, @event));
            if (index < 0)
            {
                index = _outbox.Count;
                _outbox.Add((@event, []));
            }

            _outbox[index].Deliveries.Add(deliver);
        }
    }

    public void Publish(int index, FillRaceNode[] nodes)
    {
        List<Action<FillRaceNode>> deliveries;
        lock (_gate)
        {
            deliveries = _outbox[index].Deliveries;
            _outbox.RemoveAt(index);
        }

        foreach (var node in nodes.Where(node => node != this))
        {
            node._inbox.Enqueue(() => deliveries.ForEach(deliver => deliver(node)));
        }
    }

    public async Task HearAsync()
    {
        _inbox.TryDequeue(out var deliver);
        deliver!();
        await SettledAsync();
    }

    /// <summary>Waits until every undo has ended, waits for its command to land, or waits for a command that holds the key.</summary>
    public Task SettledAsync() => UntilAsync(() =>
    {
        // A load that joined another ends with it, a moment later.
        Reap();
        var undoing = Undoing;
        lock (_gate)
        {
            var landing = _commands.Count(static command => command.Load is null);
            return undoing == landing || (undoing == landing + 1 && UndoWaits && _commands.Exists(static command => command.Locks));
        }
    });

    public abstract Task RemoveAsync(string key);

    public abstract Task WriteAsync(string key, string value, bool wide);

    /// <summary>Gives the stored value a new lifetime.</summary>
    public abstract Task RefreshAsync(string key);

    public virtual Task MergeAsync(string key) => throw new NotSupportedException();

    public abstract string? Stored(string key);

    public abstract Task<string?> ReadAsync(string key);

    protected abstract Task LoadAsync(string key, int slot, Func<CancellationToken, Task<string>> generator);

    /// <summary>Asked for each fill and removal on its way to the store; null lets it land at once.</summary>
    protected Task? Sending(bool removal)
    {
        if (removal ? _own : !_hold)
        {
            return null;
        }

        var command = new Command(removal ? null : _storing, removal || _storing!.Locks);
        lock (_gate)
        {
            _commands.Add(command);
        }

        if (removal)
        {
            Interlocked.Increment(ref _undos);
        }

        return command.Landing.Task;
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        // The bound turns a wait that never ends into a failure; it is not a delay.
        for (var i = 0; !condition(); i++)
        {
            Ct.ThrowIfCancellationRequested();
            i.Should().BeLessThan(20_000_000, "the step ends");
            await Task.Yield();
        }
    }

    private void Reap()
    {
        for (var i = 0; i < Slots; i++)
        {
            if (_loads[i] is { Task.IsCompleted: true } load)
            {
                load.Task.GetAwaiter().GetResult();
                _loads[i] = null;
            }
        }
    }

    private sealed class Load(bool locks)
    {
        private volatile bool _entered;

        public Task Task { get; set; } = Task.CompletedTask;

        public TaskCompletionSource Made { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool Sent { get; set; }

        public bool Locks { get; } = locks;

        public bool Entered => _entered;

        public void Enter() => _entered = true;
    }

    private sealed class Command(Load? load, bool locks)
    {
        public Load? Load { get; } = load;

        public bool Locks { get; } = locks;

        public TaskCompletionSource Landing { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
