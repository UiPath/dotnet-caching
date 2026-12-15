using System.Reflection;
using System.Text;

namespace UiPath.Caching.Config;

/// <summary>Compiles the methods a host runs at start on a background thread, so the start path finds most of them compiled.</summary>
internal static class StartupPrecompile
{
    internal const string DisableSwitch = "UiPath.Caching.DisableStartupPrecompile";
    internal const string ResourceName = "UiPath.Caching.StartupMethods.txt";
    internal const string RedisMarker = "redis";
    private const string ThreadName = "UiPath.Caching startup precompile";

    // The compiler numbers state machines, closures and lambdas by position; the list names them without the numbers, so an edit nearby keeps it valid.
    private static readonly string[] Ordinals = ["d__", "b__", "DisplayClass"];
    private static int Started;
    private static volatile bool RedisRegistered;

    /// <summary>Called once the container is registered with caching on, so the Redis lines are known to be wanted or not.</summary>
    internal static void Start()
    {
        if (!ShouldStart(IsDisabledBySwitch(), Environment.ProcessorCount, RuntimeFeature.IsDynamicCodeCompiled) || !TryClaim(ref Started))
        {
            return;
        }

        try
        {
            new Thread(Run) { IsBackground = true, Name = ThreadName, Priority = ThreadPriority.BelowNormal }.Start();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // No threads on this platform: the host compiles each method where it is first called.
        }
    }

    internal static void IncludeRedis() => RedisRegistered = true;

    // One core would run the thread at the main thread's expense, and without a JIT there is nothing to compile.
    internal static bool ShouldStart(bool disabled, int processorCount, bool dynamicCodeCompiled) =>
        !disabled && processorCount > 1 && dynamicCodeCompiled;

    internal static bool TryClaim(ref int started) => Interlocked.Exchange(ref started, 1) == 0;

    internal static bool Wants(string line, bool redisRegistered) => line.Length > 0 && (redisRegistered || !IsRedisLine(line));

    internal static bool IsDisabledBySwitch() => AppContext.TryGetSwitch(DisableSwitch, out var disabled) && disabled;

    internal static bool IsRedisLine(string line) => line.StartsWith(RedisMarker + "\t", StringComparison.Ordinal);

    [SuppressMessage("Major Code Smell", "S3267:Loops should be simplified with LINQ expressions", Justification = "Runs for each character of each name; a LINQ call would allocate a closure each time.")]
    internal static string Normalize(string name)
    {
        if (name.AsSpan().IndexOfAny('<', '|') < 0)
        {
            return name;
        }

        var result = new StringBuilder(name.Length);
        var i = 0;
        while (i < name.Length)
        {
            if (name[i] == '|')
            {
                i = SkipOrdinal(name, i + 1);
                continue;
            }

            result.Append(name[i++]);
            foreach (var ordinal in Ordinals)
            {
                if (EndsWith(result, ordinal))
                {
                    i = SkipOrdinal(name, i);
                    break;
                }
            }
        }

        return result.ToString();
    }

    private static void Run()
    {
        try
        {
            var resolver = new Resolver();
            using var stream = typeof(StartupPrecompile).Assembly.GetManifestResourceStream(ResourceName);
            if (stream is null)
            {
                return;
            }

            using var reader = new StreamReader(stream);
            while (reader.ReadLine() is { } line)
            {
                if (Wants(line, RedisRegistered))
                {
                    PrepareLine(resolver, line);
                }
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Best effort: a method left out is compiled where it is first called.
        }
    }

    private static void PrepareLine(Resolver resolver, string line)
    {
        try
        {
            foreach (var method in resolver.Resolve(line))
            {
                RuntimeHelpers.PrepareMethod(method.MethodHandle);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Best effort, as above; the next line still runs.
        }
    }

    // Skips digits, then an optional underscore and more digits.
    private static int SkipOrdinal(string name, int i)
    {
        var start = i;
        while (i < name.Length && char.IsAsciiDigit(name[i]))
        {
            i++;
        }

        if (i > start && i + 1 < name.Length && name[i] == '_' && char.IsAsciiDigit(name[i + 1]))
        {
            i++;
            while (i < name.Length && char.IsAsciiDigit(name[i]))
            {
                i++;
            }
        }

        return i;
    }

    private static bool EndsWith(StringBuilder text, string suffix)
    {
        if (text.Length < suffix.Length)
        {
            return false;
        }

        for (var i = 0; i < suffix.Length; i++)
        {
            if (text[text.Length - suffix.Length + i] != suffix[i])
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>Finds the methods of list lines, each an optional Redis marker, a type and then its method names, tab-separated, reading each type's members once.</summary>
    [SuppressMessage("Major Code Smell", "S3011:Reflection should not be used to increase accessibility of classes, methods, or fields", Justification = "Only compiles this library's own methods; nothing is invoked.")]
    internal sealed class Resolver
    {
        private const BindingFlags Declared = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

        private readonly Assembly[] _assemblies = [typeof(StartupPrecompile).Assembly, typeof(CacheOptions).Assembly];
        private readonly Dictionary<Type, Dictionary<string, List<MethodBase>>> _members = [];

        internal List<MethodBase> Resolve(string line, List<string>? missing = null)
        {
            var parts = line.Split('\t');
            var first = IsRedisLine(line) ? 1 : 0;
            var types = ResolveTypes(parts[first]);
            var methods = new List<MethodBase>();
            for (var i = first + 1; i < parts.Length; i++)
            {
                var count = methods.Count;
                foreach (var type in types)
                {
                    if (MembersOf(type).TryGetValue(parts[i], out var found))
                    {
                        methods.AddRange(found);
                    }
                }

                if (methods.Count == count)
                {
                    missing?.Add(parts[first] + "::" + parts[i]);
                }
            }

            return methods;
        }

        private static void Add(Dictionary<string, List<MethodBase>> members, MethodBase[] candidates)
        {
            foreach (var candidate in candidates)
            {
                if (candidate.IsAbstract || candidate.ContainsGenericParameters)
                {
                    continue;
                }

                var name = Normalize(candidate.Name);
                if (!members.TryGetValue(name, out var list))
                {
                    members[name] = list = [];
                }

                list.Add(candidate);
            }
        }

        private List<Type> ResolveTypes(string name)
        {
            var segments = name.Split('+');
            var types = new List<Type>();
            foreach (var assembly in _assemblies)
            {
                if (assembly.GetType(segments[0]) is { } top)
                {
                    types.Add(top);
                }
            }

            for (var i = 1; i < segments.Length; i++)
            {
                var nested = new List<Type>();
                foreach (var type in types)
                {
                    foreach (var candidate in type.GetNestedTypes(Declared))
                    {
                        if (Normalize(candidate.Name) == segments[i])
                        {
                            nested.Add(candidate);
                        }
                    }
                }

                types = nested;
            }

            return types;
        }

        private Dictionary<string, List<MethodBase>> MembersOf(Type type)
        {
            if (_members.TryGetValue(type, out var members))
            {
                return members;
            }

            members = [];
            if (!type.ContainsGenericParameters)
            {
                Add(members, type.GetConstructors(Declared));
                Add(members, type.GetMethods(Declared));
            }

            _members[type] = members;
            return members;
        }
    }
}
