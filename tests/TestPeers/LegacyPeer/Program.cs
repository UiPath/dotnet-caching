using System.Globalization;
using System.Text.Json;
using System.Threading.Channels;
using StackExchange.Redis;
using UiPath.Caching.Migration.Tests.MixedVersion;

if (bool.Parse(args[7]))
{
    await using var source = new GoldenRedisPeer(await ConnectionMultiplexer.ConnectAsync(args[0]), args[1]);
    await ServeAsync(source.ExecuteAsync);
}
else
{
    Action? subscriptionHeld = bool.Parse(args[5]) ? WriteSubscriptionHeld : null;
    var cap = TimeSpan.FromTicks(long.Parse(args[3], CultureInfo.InvariantCulture));
    await using var peer = new LibraryPeer(args[0], args[1], args[2], cap, bool.Parse(args[4]), subscriptionHeld, bool.Parse(args[6]));
    await ServeAsync(peer.ExecuteAsync);
}

static async Task ServeAsync(Func<PeerCommand, CancellationToken, Task<PeerReply>> execute)
{
    using var stopping = new CancellationTokenSource();
    var commands = Channel.CreateUnbounded<PeerCommand>();
    var input = Task.Run(() => ReadCommandsAsync(commands.Writer));
    var worker = ExecuteCommandsAsync(execute, commands.Reader, stopping.Token);

    if (await Task.WhenAny(input, worker) == input)
    {
        await stopping.CancelAsync();
        try
        {
            await worker;
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
        }

        await input;
    }
    else
    {
        await worker;
    }
}

static async Task ReadCommandsAsync(ChannelWriter<PeerCommand> commands)
{
    using var stdin = new StreamReader(Console.OpenStandardInput());
    while (await stdin.ReadLineAsync() is { } line)
    {
        var command = JsonSerializer.Deserialize<PeerCommand>(line) ?? throw new InvalidOperationException("Expected a peer command.");
        commands.TryWrite(command);
    }
}

static async Task ExecuteCommandsAsync(Func<PeerCommand, CancellationToken, Task<PeerReply>> execute, ChannelReader<PeerCommand> commands, CancellationToken token)
{
    await foreach (var command in commands.ReadAllAsync(token))
    {
        var reply = await execute(command, token);
        Console.WriteLine(JsonSerializer.Serialize(reply));
    }
}

static void WriteSubscriptionHeld() => Console.WriteLine(JsonSerializer.Serialize(new PeerReply("subscription held")));
