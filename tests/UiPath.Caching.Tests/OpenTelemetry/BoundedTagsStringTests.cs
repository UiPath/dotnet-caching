using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.Metadata.Ecma335;
using System.Reflection.PortableExecutable;

namespace UiPath.Caching.Tests.OpenTelemetry;

public class BoundedTagsStringTests
{
    private const string BoundedTagsTypeName = "UiPath.Caching.OpenTelemetry.BoundedTags";
    private const string AllowedField = "Allowed";
    private const string ExceptionKeysField = "ExceptionKeys";
    private const string StackKeyField = "StackKey";

    [Fact]
    public void Every_event_name_and_key_of_the_allowlist_is_a_string_the_library_sends()
    {
        var type = typeof(global::UiPath.Caching.OpenTelemetry.CachingTelemetryProvider).Assembly.GetType(BoundedTagsTypeName, throwOnError: true)!;
        var allowed = (IEnumerable<(string Event, string Key)>)Static(type, AllowedField);
        var exceptionKeys = (IEnumerable<string>)Static(type, ExceptionKeysField);
        var stackKey = (string)type.GetField(StackKeyField, BindingFlags.NonPublic | BindingFlags.Static)!.GetRawConstantValue()!;
        var sent = UserStrings(typeof(Metrics).Assembly);

        var expected = allowed.SelectMany(pair => new[] { pair.Event, pair.Key }).Concat(exceptionKeys).Append(stackKey).Distinct();

        expected.Where(name => !sent.Contains(name)).Should().BeEmpty("the allowlist must name strings the library sends, or a rename silently drops the tag");
    }

    private static object Static(Type type, string name) => type.GetField(name, BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;

    private static HashSet<string> UserStrings(Assembly assembly)
    {
        using var peReader = new PEReader(File.OpenRead(assembly.Location));
        var reader = peReader.GetMetadataReader();
        var strings = new HashSet<string>(StringComparer.Ordinal);
        for (var handle = reader.GetNextHandle(default(UserStringHandle)); !handle.IsNil; handle = reader.GetNextHandle(handle))
        {
            strings.Add(reader.GetUserString(handle));
        }

        return strings;
    }
}
