using System.Net;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The mark of a fake server in the barrier tests: it answers the commands that name the mark, and tells the reads before a write from those after the raise.</summary>
internal sealed class FakeMark(Func<EndPoint?> owner, Func<int, string> raisedId, string heldId)
{
    public static readonly RedisKey Key = "barriertest:{fake}:mark";

    /// <summary>Whether a raise ran and the INFO after it did not yet: the reads now are those that close the proof.</summary>
    public bool Closing { get; private set; }

    /// <summary>The id a write finds; null when there is no mark.</summary>
    public string? Held { get; set; } = heldId;

    /// <summary>Whether the raise leaves its id behind as the one the next write finds.</summary>
    public bool Keeps { get; set; }

    public int Raises { get; private set; }

    /// <summary>The run id each raise carried.</summary>
    public List<string> RunIds { get; } = [];

    /// <summary>The id each raise was bound to; empty for one that may make a new id.</summary>
    public List<string> BoundIds { get; } = [];

    /// <summary>What the reply of a raise waits for.</summary>
    public Task RaiseHeld { get; set; } = Task.CompletedTask;

    /// <summary>What the server and the transaction ran, in order.</summary>
    public List<string> Commands { get; } = [];

    /// <summary>Turns a replication id of a fake into the id of a mark; an empty one stays empty, which no reader takes for an id.</summary>
    public static string IdOf(string replicationId) =>
        replicationId.Length == 0 ? replicationId : "m" + Convert.ToHexStringLower(System.Text.Encoding.UTF8.GetBytes(replicationId)).PadLeft(32, '0')[^32..];

    /// <summary>What the database and its transactions answer to a command on the mark; null for every other command.</summary>
    public object? Answer(MethodInfo method, object?[] args) => (method.Name, args) switch
    {
        ("get_Database", _) => 0,
        (nameof(IDatabase.ExecuteAsync), ["ECHO", ICollection<object> echoed, ..]) => Task.FromResult(RedisResult.Create((RedisValue)echoed.Single().ToString())),
        (nameof(IDatabase.HashGetAsync), [RedisKey key, ..]) when key == Key => Look(),
        _ => null,
    };

    /// <summary>What a server answers to the raise; null for every other command. One that does not own the mark sends the caller elsewhere.</summary>
    public object? Answer(EndPoint server, MethodInfo method, object?[] args) => (method.Name, args) switch
    {
        (nameof(IServer.ExecuteAsync), [int, "EVAL", ICollection<object> call, CommandFlags flags]) =>
            Equals(server, owner()) ? Raise([.. call], flags) : Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "MOVED 1234 b:6379")),
        _ => null,
    };

    public bool CloseRead()
    {
        var closing = Closing;
        Closing = false;
        return closing;
    }

    private Task<RedisValue> Look()
    {
        Commands.Add("HGET mark");
        return Task.FromResult((RedisValue)Held);
    }

    private Task<RedisResult> Raise(object[] call, CommandFlags flags)
    {
        flags.Should().Be(CommandFlags.DemandMaster | CommandFlags.NoRedirect);
        call[..3].Should().Equal(MarkScripts.Raise, 1, Key);
        Commands.Add("RAISE");
        RunIds.Add(call[3].ToString()!);
        BoundIds.Add(call[8].ToString()!);
        string id;
        try
        {
            id = raisedId(Raises++);
        }
        catch (Exception ex)
        {
            return Task.FromException<RedisResult>(ex);
        }

        Closing = true;
        if (Keeps)
        {
            Held = id;
        }

        return ReplyAsync();

        async Task<RedisResult> ReplyAsync()
        {
            await RaiseHeld;
            return RedisResult.Create([(RedisValue)id, "0", 0]);
        }
    }
}
