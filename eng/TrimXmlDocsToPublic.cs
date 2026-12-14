using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Reflection.Metadata;
using System.Reflection.PortableExecutable;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;
using Microsoft.Build.Framework;
using Microsoft.Build.Utilities;

/// <summary>Keeps the XML doc members visible outside the assembly and writes them without indentation.</summary>
public class TrimXmlDocsToPublic : Task
{
    private const string MembersElement = "members";
    private const string MemberElement = "member";
    private const string NameAttribute = "name";
    private const string CodeElement = "code";
    private const string InheritDocElement = "inheritdoc";
    private const string CrefAttribute = "cref";
    private const int MaxReportedIds = 20;

    private static readonly Regex Whitespace = new Regex(@"\s+", RegexOptions.Compiled);

    // Whitespace next to these elements is layout, not a word gap.
    private static readonly HashSet<string> BlockElements = new HashSet<string>(StringComparer.Ordinal)
    {
        "doc", "assembly", "name", MembersElement, MemberElement, "summary", "remarks", "param", "typeparam", "returns",
        "value", "exception", "example", "para", "list", "listheader", "item", "term", "description", CodeElement,
        "inheritdoc", "permission", "include",
    };

    private static readonly HashSet<string> ContainerElements = new HashSet<string>(StringComparer.Ordinal)
    {
        "doc", "assembly", MembersElement, MemberElement, "list", "listheader", "item",
    };

    [Required]
    public string AssemblyPath { get; set; }

    [Required]
    public string DocumentationPath { get; set; }

    public override bool Execute()
    {
        Dictionary<string, bool> visibility;
        using (var stream = File.OpenRead(AssemblyPath))
        using (var pe = new PEReader(stream))
        {
            visibility = DocIds.Collect(pe.GetMetadataReader());
        }

        var document = XDocument.Load(DocumentationPath, LoadOptions.PreserveWhitespace);
        var members = document.Root.Element(MembersElement);
        if (members == null)
        {
            return true;
        }

        // An ID the metadata does not explain could be a public member; fail instead of dropping its doc.
        var unknown = new List<string>();
        var total = 0;
        foreach (var member in members.Elements(MemberElement).ToList())
        {
            total++;
            var id = (string)member.Attribute(NameAttribute);
            bool visible;
            if (id == null || !visibility.TryGetValue(id, out visible))
            {
                unknown.Add(id ?? "(no name)");
            }
            else if (!visible)
            {
                member.Remove();
            }
        }

        if (unknown.Count > 0)
        {
            foreach (var id in unknown.Take(MaxReportedIds))
            {
                Log.LogError("XML doc member '{0}' matches no member of {1}, so its visibility is unknown. -p:PublicXmlDocs=false skips the trim.", id, Path.GetFileName(AssemblyPath));
            }

            return false;
        }

        if (!CheckInheritedDocs(members, visibility))
        {
            return false;
        }

        Compact(document.Root);
        Save(document);

        Log.LogMessage(MessageImportance.Normal, "{0}: kept {1} of {2} doc members.", Path.GetFileName(DocumentationPath), members.Elements(MemberElement).Count(), total);
        return true;
    }

    // A kept member whose inheritdoc points at a dropped member would show an empty tooltip.
    private bool CheckInheritedDocs(XElement members, Dictionary<string, bool> visibility)
    {
        var ok = true;
        foreach (var inherit in members.Descendants(InheritDocElement))
        {
            var cref = (string)inherit.Attribute(CrefAttribute);
            bool visible;
            if (cref != null && visibility.TryGetValue(cref, out visible) && !visible)
            {
                var member = inherit.Ancestors(MemberElement).First();
                Log.LogError("XML doc member '{0}' inherits its doc from '{1}', which is not public, so the packed doc would be empty.", (string)member.Attribute(NameAttribute), cref);
                ok = false;
            }
        }

        return ok;
    }

    // Written beside the original and moved over it, so a stopped write never leaves a truncated file.
    private void Save(XDocument document)
    {
        var temporary = DocumentationPath + ".tmp";
        var settings = new XmlWriterSettings { Indent = false, Encoding = new UTF8Encoding(false) };
        using (var writer = XmlWriter.Create(temporary, settings))
        {
            document.Save(writer);
        }

        File.Delete(DocumentationPath);
        File.Move(temporary, DocumentationPath);
    }

    private static void Compact(XElement root)
    {
        foreach (var text in root.DescendantNodes().OfType<XText>().Where(t => !(t is XCData)).ToList())
        {
            if (text.Ancestors().Any(a => a.Name.LocalName == CodeElement))
            {
                continue;
            }

            var value = Whitespace.Replace(text.Value, " ");
            if (value == " " && ContainerElements.Contains(text.Parent.Name.LocalName))
            {
                value = string.Empty;
            }

            if (IsEdge(text.PreviousNode))
            {
                value = value.TrimStart();
            }

            if (IsEdge(text.NextNode))
            {
                value = value.TrimEnd();
            }

            if (value.Length == 0)
            {
                text.Remove();
            }
            else
            {
                text.Value = value;
            }
        }
    }

    private static bool IsEdge(XNode node)
    {
        var element = node as XElement;
        return node == null || (element != null && BlockElements.Contains(element.Name.LocalName));
    }
}

/// <summary>Builds documentation comment IDs for every type and member in metadata, with whether callers outside the assembly see it.</summary>
internal static class DocIds
{
    public static Dictionary<string, bool> Collect(MetadataReader reader)
    {
        var provider = new DocIdTypeProvider();
        var map = new Dictionary<string, bool>(StringComparer.Ordinal);
        foreach (var handle in reader.TypeDefinitions)
        {
            var type = reader.GetTypeDefinition(handle);
            var typeId = provider.GetTypeFromDefinition(reader, handle, 0);
            var typeVisible = IsVisible(reader, type);
            Add(map, "T:" + typeId, typeVisible);

            foreach (var methodHandle in type.GetMethods())
            {
                var method = reader.GetMethodDefinition(methodHandle);
                Add(map, MethodId(reader, provider, typeId, method), typeVisible && IsVisible(method.Attributes));
            }

            foreach (var fieldHandle in type.GetFields())
            {
                var field = reader.GetFieldDefinition(fieldHandle);
                var access = (MethodAttributes)(int)(field.Attributes & FieldAttributes.FieldAccessMask);
                Add(map, "F:" + typeId + "." + MemberName(reader.GetString(field.Name)), typeVisible && IsVisible(access));
            }

            foreach (var propertyHandle in type.GetProperties())
            {
                var property = reader.GetPropertyDefinition(propertyHandle);
                var accessors = property.GetAccessors();
                var id = new StringBuilder("P:").Append(typeId).Append('.').Append(MemberName(reader.GetString(property.Name)));
                AppendParameters(id, property.DecodeSignature(provider, null).ParameterTypes);
                Add(map, id.ToString(), typeVisible && (IsVisible(reader, accessors.Getter) || IsVisible(reader, accessors.Setter)));
            }

            foreach (var eventHandle in type.GetEvents())
            {
                var @event = reader.GetEventDefinition(eventHandle);
                Add(map, "E:" + typeId + "." + MemberName(reader.GetString(@event.Name)), typeVisible && IsVisible(reader, @event.GetAccessors().Adder));
            }
        }

        return map;
    }

    // Conversion operators end in ~ReturnType, since their parameters alone do not tell them apart.
    private static string MethodId(MetadataReader reader, DocIdTypeProvider provider, string typeId, MethodDefinition method)
    {
        var name = reader.GetString(method.Name);
        var signature = method.DecodeSignature(provider, null);
        var id = new StringBuilder("M:").Append(typeId).Append('.').Append(MemberName(name));
        if (signature.GenericParameterCount > 0)
        {
            id.Append("``").Append(signature.GenericParameterCount);
        }

        AppendParameters(id, signature.ParameterTypes);
        if (name == "op_Implicit" || name == "op_Explicit" || name == "op_CheckedExplicit")
        {
            id.Append('~').Append(signature.ReturnType);
        }

        return id.ToString();
    }

    private static void Add(Dictionary<string, bool> map, string id, bool visible)
    {
        bool existing;
        map[id] = map.TryGetValue(id, out existing) ? existing || visible : visible;
    }

    private static void AppendParameters(StringBuilder id, ImmutableArray<string> parameters)
    {
        if (parameters.Length > 0)
        {
            id.Append('(').Append(string.Join(",", parameters)).Append(')');
        }
    }

    // Constructors become #ctor; explicit interface implementations keep their dotted name with '#'.
    private static string MemberName(string name)
    {
        if (name == ".ctor" || name == ".cctor")
        {
            return "#" + name.Substring(1);
        }

        return name.Replace('.', '#').Replace('<', '{').Replace('>', '}');
    }

    private static bool IsVisible(MetadataReader reader, TypeDefinition type)
    {
        switch (type.Attributes & TypeAttributes.VisibilityMask)
        {
            case TypeAttributes.Public:
                return true;
            case TypeAttributes.NestedPublic:
            case TypeAttributes.NestedFamily:
            case TypeAttributes.NestedFamORAssem:
                return IsVisible(reader, reader.GetTypeDefinition(type.GetDeclaringType()));
            default:
                return false;
        }
    }

    private static bool IsVisible(MetadataReader reader, MethodDefinitionHandle accessor)
    {
        return !accessor.IsNil && IsVisible(reader.GetMethodDefinition(accessor).Attributes);
    }

    private static bool IsVisible(MethodAttributes attributes)
    {
        var access = attributes & MethodAttributes.MemberAccessMask;
        return access == MethodAttributes.Public || access == MethodAttributes.Family || access == MethodAttributes.FamORAssem;
    }
}

/// <summary>Formats signature types the way documentation comment IDs spell them.</summary>
internal sealed class DocIdTypeProvider : ISignatureTypeProvider<string, object>
{
    private static readonly Regex Arity = new Regex(@"`(\d+)", RegexOptions.Compiled);

    // A file-local type is emitted as <File>F{hash}__Name; its doc ID uses Name.
    private static readonly Regex FileLocalName = new Regex(@"^<[^>]*>F[0-9A-F]+__(.+)$", RegexOptions.Compiled);

    public string GetTypeFromDefinition(MetadataReader reader, TypeDefinitionHandle handle, byte rawTypeKind)
    {
        var type = reader.GetTypeDefinition(handle);
        var name = FileLocalName.Replace(reader.GetString(type.Name), "$1");
        var declaring = type.GetDeclaringType();
        if (!declaring.IsNil)
        {
            return GetTypeFromDefinition(reader, declaring, rawTypeKind) + "." + name;
        }

        return Qualify(reader.GetString(type.Namespace), name);
    }

    public string GetTypeFromReference(MetadataReader reader, TypeReferenceHandle handle, byte rawTypeKind)
    {
        var type = reader.GetTypeReference(handle);
        var name = reader.GetString(type.Name);
        if (type.ResolutionScope.Kind == HandleKind.TypeReference)
        {
            return GetTypeFromReference(reader, (TypeReferenceHandle)type.ResolutionScope, rawTypeKind) + "." + name;
        }

        return Qualify(reader.GetString(type.Namespace), name);
    }

    public string GetTypeFromSpecification(MetadataReader reader, object genericContext, TypeSpecificationHandle handle, byte rawTypeKind)
    {
        return reader.GetTypeSpecification(handle).DecodeSignature(this, genericContext);
    }

    // List`1 instantiated with T reads List{T}; a nested type of a generic type takes its share of the arguments.
    public string GetGenericInstantiation(string genericType, ImmutableArray<string> typeArguments)
    {
        var next = 0;
        return Arity.Replace(genericType, match =>
        {
            var count = int.Parse(match.Groups[1].Value);
            var arguments = typeArguments.Skip(next).Take(count);
            next += count;
            return "{" + string.Join(",", arguments) + "}";
        });
    }

    public string GetArrayType(string elementType, ArrayShape shape)
    {
        return elementType + "[" + string.Join(",", Enumerable.Repeat("0:", shape.Rank)) + "]";
    }

    public string GetSZArrayType(string elementType) => elementType + "[]";

    public string GetByReferenceType(string elementType) => elementType + "@";

    public string GetPointerType(string elementType) => elementType + "*";

    public string GetPinnedType(string elementType) => elementType;

    public string GetModifiedType(string modifier, string unmodifiedType, bool isRequired) => unmodifiedType;

    public string GetGenericTypeParameter(object genericContext, int index) => "`" + index;

    public string GetGenericMethodParameter(object genericContext, int index) => "``" + index;

    public string GetFunctionPointerType(MethodSignature<string> signature) => "=FUNC:" + signature.ReturnType;

    public string GetPrimitiveType(PrimitiveTypeCode typeCode) => "System." + typeCode;

    private static string Qualify(string ns, string name) => ns.Length == 0 ? name : ns + "." + name;
}
