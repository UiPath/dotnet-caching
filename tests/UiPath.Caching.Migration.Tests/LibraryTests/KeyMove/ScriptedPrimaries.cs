using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A primary that answers INFO, CONFIG GET and the generation read from scripts, so a test can make any of them fail or change between reads.
internal sealed class ScriptedPrimary
{
    public const string Memory = "# Memory\r\nused_memory:1000\r\nused_memory_startup:200\r\nmaxmemory:0\r\n";
    public const string Persistence = "# Persistence\r\naof_enabled:1\r\naof_last_write_status:ok\r\naof_last_bgrewrite_status:ok\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n";
    public const string Keyspace = "# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0\r\ndb2:keys=4,expires=0,avg_ttl=0\r\n";

    private const string ScanCommand = "SCAN";
    private readonly Dictionary<string, int> _reads = [];
    private int _generations;

    public ScriptedPrimary(EndPoint endPoint)
    {
        EndPoint = endPoint;
        Server = InterceptingProxy.Wrap<IServer>(null!, Intercept);
    }

    public EndPoint EndPoint { get; }

    public IServer Server { get; }

    // The text of an INFO section, given the section and the number of the read of that section (from 1); a throw fails the read.
    public Func<string, int, string> Info { get; set; } = (section, _) => section switch
    {
        "memory" => Memory,
        "persistence" => Persistence,
        "keyspace" => Keyspace,
        "modules" => "# Modules\r\n",
        _ => throw new NotSupportedException(section),
    };

    // The keys of each database with their Redis type names; SCAN lists them in one page and TYPE answers from them.
    public Dictionary<int, Dictionary<RedisKey, string>> Databases { get; } = [];

    // The field count HLEN answers for a key; the commands issued are recorded in HashLengthReads.
    public Dictionary<RedisKey, long> HashLengths { get; } = [];

    // The value HGET answers for a hash's owner marker field, by key; a hash with no entry has no marker.
    public Dictionary<RedisKey, string> OwnerMarkers { get; } = [];

    // The value GET answers for a string key; a key with no entry answers nil.
    public Dictionary<RedisKey, string> StringValues { get; } = [];

    // The milliseconds PTTL answers for a key: -1 for a key with no expiry; a key with no entry has a long one.
    public Dictionary<RedisKey, long> RemainingLifetimes { get; } = [];

    // The answers PTTL gives for a key one read after another, before it falls back to its RemainingLifetimes entry.
    public Dictionary<RedisKey, Queue<long>> RemainingLifetimeSequences { get; } = [];

    // Keys a SCAN page lists twice, as a SCAN may when the table is resized.
    public HashSet<RedisKey> RepeatedInScan { get; } = [];

    // Keys that expire right after the first TYPE that reads them: a later TYPE, GET or HGET finds them gone.
    public HashSet<RedisKey> VanishAfterType { get; } = [];

    // Keys whose lease expires between GET and PTTL: the first PTTL says -2, and a later read finds whatever replaced it.
    public HashSet<RedisKey> ExpireAtFirstPttl { get; } = [];

    // Keys whose value another writer changes right after the first PTTL: the value is replaced by the one given.
    public Dictionary<RedisKey, string> ReplaceAtFirstPttl { get; } = [];

    // Keys that vanish after the given number of TYPE reads of them (the first read counts as 1).
    public Dictionary<RedisKey, int> VanishAfterTypeReads { get; } = [];

    public int ScanCountHint { get; private set; }

    public List<RedisKey> HashLengthReads { get; } = [];

    // The key of every PTTL the primary answered, in order.
    public List<RedisKey> LifetimeReads { get; } = [];

    // The MATCH pattern of every SCAN the primary answered; the keys of a page are the ones that match it.
    public List<string> ScanPatterns { get; } = [];

    // The value CONFIG GET maxmemory answers; a throw fails the read.
    public Func<string> MaxMemory { get; set; } = () => "0";

    // The INFO text the generation read gets, given the number of the read (from 1).
    public Func<int, string> Generation { get; set; } = _ => "role:master\r\nrun_id:run1\r\nmaster_replid:replid1\r\n";

    public int GenerationReads => Volatile.Read(ref _generations);

    public int InfoReads(string section) => _reads.GetValueOrDefault(section);

    public MasterLayout Layout(int configuredReplicas = 0, int from = 0, int to = HashSlot.Count - 1) =>
        new(EndPoint, [new SlotRange(from, to)], configuredReplicas);

    private static Task<T> Run<T>(Func<Task<T>> read)
    {
        try
        {
            return read();
        }
        catch (Exception ex)
        {
            return Task.FromException<T>(ex);
        }
    }

    private object? Intercept(System.Reflection.MethodInfo method, object?[] args) => method.Name switch
    {
        "get_EndPoint" => EndPoint,
        "get_Version" => new Version(7, 4),
        "get_IsConnected" => true,
        "get_IsReplica" => false,
        nameof(IServer.ExecuteAsync) when args[0] is int database => Run(() => Task.FromResult(Command(database, (string)args[1]!, (ICollection<object>)args[2]!))),
        nameof(IServer.InfoRawAsync) => Run(() => ReadInfo(((RedisValue)args[0]!).ToString())),
        nameof(IServer.ConfigGetAsync) => Run(() => Task.FromResult(new[] { new KeyValuePair<string, string>("maxmemory", MaxMemory()) })),
        nameof(IServer.ExecuteAsync) when args[0] is "INFO" => Run(() => Task.FromResult(RedisResult.Create((RedisValue)Generation(Interlocked.Increment(ref _generations))))),
        _ => throw new NotSupportedException(method.Name),
    };

    private RedisResult Command(int database, string command, ICollection<object> args)
    {
        var pattern = "*";
        if (command == ScanCommand)
        {
            ScanCountHint = (int)args.ElementAt(4);
            pattern = (string)args.ElementAt(2);
            lock (ScanPatterns)
            {
                ScanPatterns.Add(pattern);
            }
        }

        var keys = Databases.GetValueOrDefault(database) ?? [];
        return command switch
        {
            ScanCommand => RedisResult.Create([RedisResult.Create((RedisValue)"0"), RedisResult.Create([.. keys.Keys.Where(key => pattern == "*" || GlobPatterns.Matches(pattern, (string)key!)).SelectMany(key => RepeatedInScan.Contains(key) ? [key, key] : new[] { key }).Select(RedisResult.Create)])]),
            "TYPE" => RedisResult.Create((RedisValue)TypeOf(keys, (RedisKey)args.First())),
            "HLEN" => RedisResult.Create(HashLength((RedisKey)args.First())),
            "GET" => RedisResult.Create(StringValues.TryGetValue((RedisKey)args.First(), out var text) ? (RedisValue)text : RedisValue.Null),
            "PTTL" => Pttl((RedisKey)args.First()),
            "HGET" => RedisResult.Create(OwnerMarkers.TryGetValue((RedisKey)args.First(), out var marker) ? (RedisValue)marker : RedisValue.Null),
            _ => throw new NotSupportedException(command),
        };
    }

    private RedisResult Pttl(RedisKey key)
    {
        LifetimeReads.Add(key);
        var remaining = ExpireAtFirstPttl.Remove(key) ? -2 : NextLifetime(key);
        if (ReplaceAtFirstPttl.Remove(key, out var replacement))
        {
            StringValues[key] = replacement;
        }

        return RedisResult.Create(remaining);
    }

    private long NextLifetime(RedisKey key)
    {
        if (RemainingLifetimeSequences.GetValueOrDefault(key) is { Count: > 0 } sequence)
        {
            return sequence.Dequeue();
        }

        return RemainingLifetimes.GetValueOrDefault(key, 600_000);
    }

    private string TypeOf(Dictionary<RedisKey, string> keys, RedisKey key)
    {
        var type = keys.GetValueOrDefault(key) ?? "none";
        if (VanishAfterTypeReads.TryGetValue(key, out var reads) && --reads <= 0)
        {
            VanishAfterTypeReads.Remove(key);
            keys.Remove(key);
            StringValues.Remove(key);
            OwnerMarkers.Remove(key);
        }
        else if (reads > 0)
        {
            VanishAfterTypeReads[key] = reads;
        }

        if (VanishAfterType.Remove(key))
        {
            keys.Remove(key);
            StringValues.Remove(key);
            OwnerMarkers.Remove(key);
        }

        return type;
    }

    private long HashLength(RedisKey key)
    {
        lock (HashLengthReads)
        {
            HashLengthReads.Add(key);
        }

        return HashLengths.GetValueOrDefault(key);
    }

    private Task<string?> ReadInfo(string section)
    {
        var number = _reads[section] = _reads.GetValueOrDefault(section) + 1;
        return Task.FromResult<string?>(Info(section, number));
    }
}

// The instance layouts and the dedicated connections of scripted primaries.
internal sealed class ScriptedTopology(params ScriptedPrimary[] primaries) : IStateTopology
{
    private int _layouts;

    // The layout of a reading (from 1); defaults to every slot given to the scripted primaries in order.
    public Func<int, ClusterLayout>? Layout { get; set; }

    public Func<EndPoint, MasterProbe> Probe { get; set; } = _ => new MasterProbe(0, "noeviction");

    public Func<EndPoint, Task>? BeforeOpen { get; set; }

    public int Opened { get; private set; }

    public int Disposed { get; set; }

    public Task<ClusterLayout> ReadLayoutAsync(CancellationToken cancellationToken) => ReadInstanceLayoutAsync(cancellationToken);

    public Task<ClusterLayout> ReadInstanceLayoutAsync(CancellationToken cancellationToken, bool includeReplicaNodeList = false)
    {
        try
        {
            var reading = Interlocked.Increment(ref _layouts);
            return Task.FromResult(Layout?.Invoke(reading) ?? Evenly());
        }
        catch (Exception ex)
        {
            return Task.FromException<ClusterLayout>(ex);
        }
    }

    public Task<MasterProbe> ProbeAsync(EndPoint master, CancellationToken cancellationToken)
    {
        try
        {
            return Task.FromResult(Probe(master));
        }
        catch (Exception ex)
        {
            return Task.FromException<MasterProbe>(ex);
        }
    }

    public async Task<IMasterChannel> OpenAsync(EndPoint master, CancellationToken cancellationToken)
    {
        if (BeforeOpen is { } before)
        {
            await before(master);
        }

        Opened++;
        return new Channel(this, primaries.Single(primary => primary.EndPoint.Equals(master)));
    }

    public Task<ClockReading?> ClockAsync(EndPoint master, CancellationToken cancellationToken) => Task.FromResult<ClockReading?>(new ClockReading(TimeSpan.Zero, TimeSpan.Zero));

    public ClusterLayout Evenly() =>
        new([.. primaries.Select((primary, index) => primary.Layout(from: index * HashSlot.Count / primaries.Length, to: ((index + 1) * HashSlot.Count / primaries.Length) - 1))]);

    private sealed class Channel : IMasterChannel
    {
        private readonly ScriptedTopology _owner;

        public Channel(ScriptedTopology owner, ScriptedPrimary primary)
        {
            _owner = owner;
            Endpoint = primary.EndPoint;
            var multiplexer = InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, _) =>
                method.Name == nameof(IConnectionMultiplexer.GetServer) ? primary.Server : throw new NotSupportedException(method.Name));
            StateDatabase = InterceptingProxy.Wrap<IDatabase>(null!, (method, _) =>
                method.Name == "get_Multiplexer" ? multiplexer : throw new NotSupportedException(method.Name));
        }

        public EndPoint Endpoint { get; }

        public MoveScripts Control => throw new NotSupportedException();

        public IDatabase ControlDatabase => throw new NotSupportedException();

        public MoveScripts State => throw new NotSupportedException();

        public IDatabase StateDatabase { get; }

        public IDatabase ProbeDatabase => StateDatabase;

        public Task<EndPoint?> ControlOwnerAsync(RedisKey key) => throw new NotSupportedException();

        public Task<EndPoint?> StateOwnerAsync(RedisKey key) => throw new NotSupportedException();

        public Task<EndPoint?> ProbeOwnerAsync(RedisKey key) => throw new NotSupportedException();

        public ValueTask DisposeAsync()
        {
            _owner.Disposed++;
            return ValueTask.CompletedTask;
        }
    }
}
