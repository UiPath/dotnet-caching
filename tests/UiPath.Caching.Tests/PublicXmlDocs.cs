using System.Reflection;
using System.Xml.Linq;

namespace UiPath.Caching.Tests;

/// <summary>Reads the XML doc file next to a library, as packed, and checks its IDs against the library's metadata.</summary>
internal static class PublicXmlDocs
{
    private const string DocExtension = ".xml";
    private const string MemberElement = "member";
    private const string NameAttribute = "name";
    private const string Constructor = "#ctor";
    private const string GenericArity = "``";

    private const BindingFlags Declared = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    public static HashSet<string> Ids(Assembly assembly) =>
        XDocument.Load(Path.ChangeExtension(assembly.Location, DocExtension))
            .Descendants(MemberElement)
            .Select(member => (string)member.Attribute(NameAttribute)!)
            .ToHashSet(StringComparer.Ordinal);

    /// <summary>The doc IDs whose type or member a caller outside the assembly cannot see.</summary>
    public static List<string> HiddenIds(Assembly assembly)
    {
        var types = TypesByDocName(assembly);
        return [.. Ids(assembly).Where(id => !IsVisible(types, id))];
    }

    private static Dictionary<string, Type> TypesByDocName(Assembly assembly) =>
        assembly.GetTypes().ToDictionary(DocName, StringComparer.Ordinal);

    private static string DocName(Type type) => type.FullName!.Replace('+', '.');

    private static bool IsVisible(Dictionary<string, Type> types, string id)
    {
        var body = id[2..];
        var parameters = body.IndexOf('(');
        var head = parameters < 0 ? body : body[..parameters];
        if (id[0] == 'T')
        {
            return types.TryGetValue(head, out var type) && type.IsVisible;
        }

        var dot = head.LastIndexOf('.');
        if (!types.TryGetValue(head[..dot], out var owner) || !owner.IsVisible)
        {
            return false;
        }

        var name = head[(dot + 1)..];
        var arity = name.IndexOf(GenericArity, StringComparison.Ordinal);
        if (arity >= 0)
        {
            name = name[..arity];
        }

        return id[0] switch
        {
            'M' when name == Constructor => owner.GetConstructors(Declared).Any(IsVisible),
            'M' => owner.GetMethods(Declared).Any(method => method.Name == name && IsVisible(method)),
            'P' => owner.GetProperties(Declared).Any(property => property.Name == name && (IsVisible(property.GetMethod) || IsVisible(property.SetMethod))),
            'F' => owner.GetFields(Declared).Any(field => field.Name == name && (field.IsPublic || field.IsFamily || field.IsFamilyOrAssembly)),
            'E' => owner.GetEvents(Declared).Any(@event => @event.Name == name && IsVisible(@event.AddMethod)),
            _ => false,
        };
    }

    private static bool IsVisible(MethodBase? method) => method is not null && (method.IsPublic || method.IsFamily || method.IsFamilyOrAssembly);
}
