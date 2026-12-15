using System.Text;
using StartupMethods;

const string DefaultOutput = "src/UiPath.Caching/Config/StartupMethods.txt";
const string RedisShape = "redis";
const string MemoryShape = "memory";
const string Usage = """
    Builds the startup method list from traces of host start. Run from the repo root.

    1. Trace each host with this assembly as a startup hook (it turns the precompile thread off):
         dotnet build eng/startup-methods -c Release
         DOTNET_STARTUP_HOOKS=<full path>/StartupMethods.dll STARTUP_METHODS_OUT=<trace> [STARTUP_METHODS_STOP=<Type::Method>] <host>
       STARTUP_METHODS_STOP names the first method the host compiles once it is ready; tracing stops there.
    2. Trace the memory-only probe of the test project:
         STARTUP_PRECOMPILE_TRACE=<trace> <test exe> -method UiPath.Caching.Tests.Config.StartupPrecompileTests.Records_the_methods_a_memory_only_host_compiles_at_start
    3. dotnet run --project eng/startup-methods -c Release -- [--out <list>] redis=<trace>... memory=<trace>...
       A redis trace comes from a host with a Redis connection, a memory trace from a host without one.
       Methods no memory trace has are marked, so a host without Redis skips them.
       A hook trace keeps only the thread that compiled the first library method, the one that registers caching;
       other threads compile their methods at the same time anyway.
    """;

var output = DefaultOutput;
var traces = new List<(bool Redis, string Path)>();
var pending = new Queue<string>(args);
while (pending.TryDequeue(out var arg))
{
    var parts = arg.Split('=', 2);
    if (arg == "--out" && pending.TryDequeue(out var path))
    {
        output = path;
    }
    else if (parts.Length == 2 && parts[0] is RedisShape or MemoryShape)
    {
        traces.Add((parts[0] == RedisShape, parts[1]));
    }
    else
    {
        await Console.Error.WriteLineAsync(Usage);
        return 2;
    }
}

if (!traces.Exists(t => t.Redis) || !traces.Exists(t => !t.Redis))
{
    await Console.Error.WriteLineAsync(Usage);
    return 2;
}

// Each method is placed by its mean relative position across the traces that have it, so the list keeps the order of first use.
var positions = new Dictionary<(string Type, string Method), List<double>>();
var inMemory = new HashSet<(string Type, string Method)>();
foreach (var (redis, path) in traces)
{
    var names = Read(path);
    for (var i = 0; i < names.Count; i++)
    {
        if (!positions.TryGetValue(names[i], out var list))
        {
            positions[names[i]] = list = [];
        }

        list.Add((double)i / names.Count);
        if (!redis)
        {
            inMemory.Add(names[i]);
        }
    }
}

var text = new StringBuilder();
(bool Redis, string Type)? current = null;
foreach (var ((type, method), _) in positions.OrderBy(p => p.Value.Average()))
{
    var key = (Redis: !inMemory.Contains((type, method)), Type: type);
    if (current != key)
    {
        if (current is not null)
        {
            text.Append('\n');
        }

        text.Append(key.Redis ? RedisShape + "\t" : "").Append(type);
        current = key;
    }

    text.Append('\t').Append(method);
}

text.Append('\n');
await File.WriteAllTextAsync(output, text.ToString());
Console.WriteLine($"{positions.Count} methods, {positions.Count - inMemory.Count} only on Redis hosts, written to {output}");
return 0;

static List<(string Type, string Method)> Read(string path)
{
    string? main = null;
    var names = new List<(string Type, string Method)>();
    foreach (var line in File.ReadLines(path))
    {
        var tab = line.IndexOf('\t');
        var thread = tab < 0 ? "" : line[..tab];
        var name = line[(tab + 1)..];
        var at = name.IndexOf("::", StringComparison.Ordinal);
        main ??= thread;
        if (at > 0 && thread == main)
        {
            names.Add((Normalize(name[..at]), Normalize(name[(at + 2)..])));
        }
    }

    return [.. names.Distinct()];
}

// Same rule as StartupPrecompile.Normalize: the compiler's ordinals are left out.
static string Normalize(string name) =>
    Ordinals.Generated().Replace(Ordinals.Local().Replace(name, ""), "$1");
