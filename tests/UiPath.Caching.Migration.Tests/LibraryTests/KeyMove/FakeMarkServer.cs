using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InterceptingProxy = UiPath.Caching.Tests.Redis.InterceptingProxy;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>One primary that holds a mark in memory, with the rule of the raise script and a hook before each command.</summary>
internal sealed class FakeMarkServer
{
    private const long Gap = 10_000;
    private const int Database = 5;
    private const string Prefix = "app:";

    private readonly TimeProvider _clock;
    private readonly Dictionary<string, string> _mark = [];
    private int _ids;
    private FakeMarkServer? _next;

    public FakeMarkServer(TimeProvider clock, string runId = "run1", string host = "primary")
    {
        _clock = clock;
        RunId = runId;
        var address = new DnsEndPoint(host, 6379);
        Owner = address;
        var inner = Substitute.For<IServer>();
        inner.EndPoint.Returns(address);
        inner.ServerType.Returns(_ => Type);
        Server = InterceptingProxy.Wrap(inner, (method, args) => (method.Name, args) switch
        {
            (nameof(IServer.ExecuteAsync), ["CLIENT", object[] and ["ID"]]) => Answer("CLIENT ID", () => RedisResult.Create((RedisValue)ClientId)),
            (nameof(IServer.ExecuteAsync), ["INFO", object[] and ["server"]]) => Answer("INFO server", () => RedisResult.Create((RedisValue)$"# Server\r\nredis_version:7.4.3\r\nrun_id:{RunId}\r\n")),
            (nameof(IServer.ExecuteAsync), ["INFO", object[] and ["replication"]]) => Answer("INFO replication", () => RedisResult.Create((RedisValue)$"# Replication\r\nrole:{InfoRole}\r\n")),
            (nameof(IServer.ExecuteAsync), [int database, "EVAL", ICollection<object> call, CommandFlags flags]) => Answer("RAISE", () => Raise(database, [.. call], flags)),
            (nameof(IServer.ExecuteAsync), [int database, "HGET", ICollection<object> call, CommandFlags flags]) => Answer(call.Last() is MarkScripts.IdField ? "ID" : "TOKEN", () => Look(database, [.. call], flags)),
            (nameof(IServer.RoleAsync), _) => Answer("ROLE", () => Role),
            _ => InterceptingProxy.Proceed,
        });
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServer(Arg.Any<EndPoint>(), Arg.Any<object?>()).Returns(call => ServerAt(call.Arg<EndPoint>()));
        var database = Substitute.For<IDatabase>();
        database.Multiplexer.Returns(multiplexer);
        database.Database.Returns(Database);
        var marked = InterceptingProxy.Wrap(database, (method, args) => (method.Name, args) switch
        {
            (nameof(IDatabase.IdentifyEndpointAsync), _) => Answer("OWNER", () => Owner),
            (nameof(IDatabase.ScriptEvaluateAsync), _) => Answer("ROUTED", () => RedisResult.Create([(RedisValue)("m" + new string('0', 32)), "1", 0])),
            (nameof(IDatabase.ExecuteAsync), ["ECHO", ICollection<object> echoed, _]) => EchoAsync(echoed.Single()),
            (nameof(IDatabase.HashGetAsync), _) => Answer("LOOK", () => (RedisValue)_mark.GetValueOrDefault("t")),
            _ => InterceptingProxy.Proceed,
        });
        Mark = new MarkRecord(marked, "lib:mg:mark");
        Proof = new MarkProof(marked, "lib:mg:mark");
    }

    public IServer Server { get; }

    public MarkRecord Mark { get; }

    public MarkProof Proof { get; }

    public string RunId { get; set; }

    public long ClientId { get; set; } = 7;

    public Role Role { get; set; } = FakeRoles.Master(1);

    public string InfoRole { get; set; } = "master";

    public ServerType Type { get; set; } = ServerType.Standalone;

    public EndPoint? Owner { get; set; }

    /// <summary>Runs before each command with its name; may change the server or throw to make the command fail.</summary>
    public Action<string>? Before { get; set; }

    /// <summary>What each command waits for before its answer.</summary>
    public Task Held { get; set; } = Task.CompletedTask;

    /// <summary>What the answer to the read of the connection's prefix waits for.</summary>
    public Task PrefixHeld { get; set; } = Task.CompletedTask;

    public List<string> Commands { get; } = [];

    public int Raises => Commands.Count(command => command == "RAISE");

    /// <summary>The raises that changed the mark.</summary>
    public int Writes { get; private set; }

    public string? Id => _mark.GetValueOrDefault("g");

    public IReadOnlyDictionary<string, string> Fields => _mark;

    public void Delete() => _mark.Clear();

    /// <summary>Makes another server the owner of the mark, as the client of this one sees it.</summary>
    public void FailOverTo(FakeMarkServer next) => (_next, Owner) = (next, next.Server.EndPoint);

    /// <summary>Takes the mark of another server as replication brings it.</summary>
    public void Replicate(FakeMarkServer from)
    {
        _mark.Clear();
        foreach (var (field, value) in from._mark)
        {
            _mark[field] = value;
        }
    }

    private static IServer Elsewhere(EndPoint endpoint)
    {
        var server = Substitute.For<IServer>();
        server.EndPoint.Returns(endpoint);
        return server;
    }

    private IServer ServerAt(EndPoint endpoint)
    {
        if (Equals(endpoint, Server.EndPoint))
        {
            return Server;
        }

        return _next is { } next && Equals(endpoint, next.Server.EndPoint) ? next.Server : Elsewhere(endpoint);
    }

    private async Task<RedisResult> EchoAsync(object echoed)
    {
        await PrefixHeld;
        return RedisResult.Create((RedisValue)(Prefix + echoed));
    }

    private async Task<T> Answer<T>(string command, Func<T> answer)
    {
        Commands.Add(command);
        Before?.Invoke(command);
        await Held;
        return answer();
    }

    private RedisResult Look(int database, object[] call, CommandFlags flags)
    {
        flags.Should().Be(CommandFlags.DemandMaster | CommandFlags.NoRedirect);
        database.Should().Be(Database);
        call[0].Should().Be((RedisKey)(Prefix + "lib:mg:mark"));
        return RedisResult.Create((RedisValue)_mark.GetValueOrDefault((string)call[1..].Should().ContainSingle().Subject));
    }

    private RedisResult Raise(int database, object[] call, CommandFlags flags)
    {
        flags.Should().Be(CommandFlags.DemandMaster | CommandFlags.NoRedirect);
        database.Should().Be(Database);
        call[..3].Should().Equal(MarkScripts.Raise, 1, (RedisKey)(Prefix + "lib:mg:mark"));
        var values = call[3..].Select(value => value.ToString()!).ToArray();
        var at = _mark.GetValueOrDefault("t");
        if (values[4].Length > 0 && values[4] != at)
        {
            return RedisResult.Create([RedisValue.EmptyString, at ?? string.Empty, 0]);
        }

        if (values[5].Length > 0 && values[5] != Id)
        {
            return RedisResult.Create([Id ?? string.Empty, at ?? string.Empty, 0]);
        }

        Writes++;
        var now = _clock.GetUtcNow().ToUnixTimeMilliseconds();
        var kept = at is not null && _mark["r"] == values[0] && Math.Abs(now - long.Parse(at, System.Globalization.CultureInfo.InvariantCulture)) <= Gap;
        if (!kept)
        {
            _mark.Clear();
            _mark["g"] = "m" + (++_ids).ToString("x32", System.Globalization.CultureInfo.InvariantCulture);
            _mark["r"] = values[0];
        }

        _mark["t"] = now.ToString(System.Globalization.CultureInfo.InvariantCulture);
        if (values[2].Length > 0)
        {
            _mark[values[2]] = values[3];
        }

        return RedisResult.Create([(RedisValue)_mark["g"], _mark["t"], kept ? 0 : 1]);
    }
}
