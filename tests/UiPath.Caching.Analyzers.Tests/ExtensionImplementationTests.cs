namespace UiPath.Caching.Analyzers.Tests;

public class ExtensionImplementationTests
{
    // Roslyn 5.0 reads no implementation for a member from metadata; the lookup must find the one later compilers report.
    [Fact]
    public void Every_extension_block_member_of_the_library_finds_the_implementation_the_compiler_reports()
    {
        var compilation = CSharpCompilation.Create("probe", references: Verify.RuntimeReferences);
        var library = compilation.References.Select(compilation.GetAssemblyOrModuleSymbol).OfType<IAssemblySymbol>().Single(assembly => assembly.Name == "UiPath.Caching.Abstractions");
        var members = Types(library.GlobalNamespace)
            .Where(type => type.IsExtension)
            .SelectMany(type => type.GetMembers().OfType<IMethodSymbol>())
            .Where(method => method.MethodKind == MethodKind.Ordinary)
            .ToList();

        Assert.NotEmpty(members);
        Assert.All(members, member =>
        {
            Assert.NotNull(member.AssociatedExtensionImplementation);
            Assert.Equal(member.AssociatedExtensionImplementation.OriginalDefinition, CacheMethods.FindImplementation(member)?.OriginalDefinition, SymbolEqualityComparer.Default);
        });
    }

    private static IEnumerable<INamedTypeSymbol> Types(INamespaceSymbol ns) =>
        ns.GetTypeMembers().SelectMany(Nested).Concat(ns.GetNamespaceMembers().SelectMany(Types));

    private static IEnumerable<INamedTypeSymbol> Nested(INamedTypeSymbol type) =>
        type.GetTypeMembers().SelectMany(Nested).Prepend(type);
}
