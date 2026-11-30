using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Xunit;

namespace UiPath.Caching.Analyzers.Tests;

public sealed class GetOrAddOverloadBindingTests
{
    private const string Untyped = "ICache";
    private const string Typed = "ICache`1";
    private const string StatelessExtension = "CacheExtensions";
    private const string StatefulExtension = "StatefulCacheExtensions";
    private const string OwnerExtension = "OwnerArgumentExtensions";
    private const string CacheKey = "CacheKey";
    private const string Handler = "CacheKeyHandler";
    private const string Batch = "KeyValuePair`2[]";
    private const string Stateless = "Func`2";
    private const string Stateful = "TState,Func`3";
    private const string BatchGenerator = "Func`3";
    private const string BatchWithArgument = "TArg,Func`4";
    private const string OwnerAndArgument = "TOwner,TArg,Func`4";
    private const string Ambiguous = "CS0121";

    // Original method definitions captured on origin/main. The descriptors retain the owner and parameter types.
    private static readonly (string Call, string Target, bool AmbiguousIn12)[] LegacyCalls =
    [
        ("""typed.GetOrAddAsync(key, async delegate { await Task.Yield(); return default; }, ct)""", Target(Typed, CacheKey, Stateless), true),
        ("""typed.GetOrAddAsync(key, id, async delegate { await Task.Yield(); return default; }, ct)""", Target(Typed, CacheKey, Stateful), true),
        ("""cache.GetOrAddAsync<string>(key, async delegate { await Task.Yield(); return default; }, policy: null)""", Target(Untyped, CacheKey, Stateless, "CachePolicy"), true),
        ("""cache.GetOrAddAsync<string, string>(key, id, async delegate { await Task.Yield(); return default; }, policy: null)""", Target(Untyped, CacheKey, Stateful, "CachePolicy"), true),
        ("""cache.GetOrAddAsync<string>(key, delegate { throw new InvalidOperationException(); }, policy)""", Target(Untyped, CacheKey, Stateless, "CachePolicy"), true),
        ("""cache.GetOrAddAsync<string, string>(key, id, delegate { throw new InvalidOperationException(); }, policy)""", Target(Untyped, CacheKey, Stateful, "CachePolicy"), true),
        ("""typed.GetOrAddAsync(key, delegate { return Task.FromResult<string?>(null); })""", Target(Typed, CacheKey, Stateless), false),
        ("""cache.GetOrAddAsync<string>(key, delegate { throw new InvalidOperationException(); })""", Target(StatelessExtension, "ICache,CacheKey", Stateless), false),
        ("""cache.GetOrAddAsync<string, string>(key, id, async delegate { await Task.Yield(); return default; })""", Target(StatefulExtension, "ICache,CacheKey", Stateful), false),
        ("""cache.GetOrAddAsync<string>($"key:{id}", async delegate { await Task.Yield(); return default; })""", Target(StatelessExtension, "ICache,CacheKey", Stateless), false),
        ("""cache.GetOrAddAsync<string>($"key:{id}", async delegate { await Task.Yield(); return default; }, policy: null)""", Target(Untyped, Handler, Stateless, "CachePolicy"), false),
        ("""typed.GetOrAddAsync($"key:{id}", async delegate { await Task.Yield(); return default; }, ct)""", Target(Typed, Handler, Stateless), false),
        ("""cache.GetOrAddAsync(key, static token => Task.FromResult<string?>(null), token: ct)""", Target(StatelessExtension, "ICache,CacheKey", Stateless), false),
        ("""cache.GetOrAddAsync(key, id, static (state, token) => Task.FromResult<string?>(state), token: ct)""", Target(StatefulExtension, "ICache,CacheKey", Stateful), false),
        ("""cache.GetOrAddAsync(key, static token => Task.FromResult<string?>(null), policy, ct)""", Target(Untyped, CacheKey, Stateless, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, static (state, token) => Task.FromResult<string?>(state), policy: null)""", Target(Untyped, CacheKey, Stateful, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, LoadAsync, policy: null)""", Target(Untyped, CacheKey, Stateless, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, LoadStateAsync, policy)""", Target(Untyped, CacheKey, Stateful, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, LoadAsync, span, policy)""", Target(Untyped, CacheKey, Stateless, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, LoadStateAsync, instant, policy)""", Target(Untyped, CacheKey, Stateful, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, LoadAsync, instant)""", Target(StatelessExtension, "ICache,CacheKey", Stateless, "DateTimeOffset"), false),
        ("""cache.GetOrAddAsync(key, id, LoadStateAsync, span)""", Target(StatefulExtension, "ICache,CacheKey", Stateful, "TimeSpan"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, LoadStateAsync)""", Target(StatefulExtension, "ICache,CacheKey", Stateful), false),
        ("""cache.GetOrAddAsync(key, LoadAsync, span)""", Target(StatelessExtension, "ICache,CacheKey", Stateless, "TimeSpan"), false),
        ("""cache.GetOrAddAsync(key, id, LoadStateAsync, instant)""", Target(StatefulExtension, "ICache,CacheKey", Stateful, "DateTimeOffset"), false),
        ("""cache.GetOrAddAsync(key, LoadAsync, instant, policy)""", Target(Untyped, CacheKey, Stateless, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, LoadStateAsync, span, policy)""", Target(Untyped, CacheKey, Stateful, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", LoadAsync, span, policy: null, token: ct)""", Target(Untyped, Handler, Stateless, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", LoadAsync, instant, policy)""", Target(Untyped, Handler, Stateless, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, LoadStateAsync, policy)""", Target(Untyped, Handler, Stateful, "CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, LoadStateAsync, instant, policy)""", Target(Untyped, Handler, Stateful, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, LoadStateAsync, span, policy)""", Target(Untyped, Handler, Stateful, "TimeSpan,CachePolicy"), false),
        ("""typed.GetOrAddAsync(key, static token => Task.FromResult<string?>(null), ct)""", Target(Typed, CacheKey, Stateless), false),
        ("""typed.GetOrAddAsync(key, id, static (state, token) => Task.FromResult<string?>(state), ct)""", Target(Typed, CacheKey, Stateful), false),
        ("""typed.GetOrAddAsync(key, LoadAsync, span)""", Target(Typed, CacheKey, Stateless, "TimeSpan"), false),
        ("""typed.GetOrAddAsync(key, LoadAsync, instant)""", Target(Typed, CacheKey, Stateless, "DateTimeOffset"), false),
        ("""typed.GetOrAddAsync(key, id, LoadStateAsync, span)""", Target(Typed, CacheKey, Stateful, "TimeSpan"), false),
        ("""typed.GetOrAddAsync(key, id, LoadStateAsync, instant)""", Target(Typed, CacheKey, Stateful, "DateTimeOffset"), false),
        ("""typed.GetOrAddAsync($"key:{id}", LoadAsync, span, ct)""", Target(Typed, Handler, Stateless, "TimeSpan"), false),
        ("""typed.GetOrAddAsync($"key:{id}", LoadAsync, instant, ct)""", Target(Typed, Handler, Stateless, "DateTimeOffset"), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, static (state, token) => Task.FromResult<string?>(state), ct)""", Target(Typed, Handler, Stateful), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, LoadStateAsync, span)""", Target(Typed, Handler, Stateful, "TimeSpan"), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, LoadStateAsync, instant)""", Target(Typed, Handler, Stateful, "DateTimeOffset"), false),
        ("""cache.GetOrAddAsync(entries, LoadBatchAsync, policy: null)""", Target(Untyped, Batch, BatchGenerator, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(entries, LoadBatchAsync, span, policy)""", Target(Untyped, Batch, BatchGenerator, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync(entries, LoadBatchAsync, instant, policy)""", Target(Untyped, Batch, BatchGenerator, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync(entries, id, static (arg, ids, token) => LoadBatchAsync(ids, token), policy)""", Target(Untyped, Batch, BatchWithArgument, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(entries, id, LoadBatchWithArgAsync, span, policy)""", Target(Untyped, Batch, BatchWithArgument, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync(entries, id, LoadBatchWithArgAsync, instant, policy)""", Target(Untyped, Batch, BatchWithArgument, "DateTimeOffset,CachePolicy"), false),
        ("""typed.GetOrAddAsync(entries, LoadBatchAsync)""", Target(Typed, Batch, BatchGenerator), false),
        ("""typed.GetOrAddAsync(entries, LoadBatchAsync, span)""", Target(Typed, Batch, BatchGenerator, "TimeSpan"), false),
        ("""typed.GetOrAddAsync(entries, LoadBatchAsync, instant)""", Target(Typed, Batch, BatchGenerator, "DateTimeOffset"), false),
        ("""typed.GetOrAddAsync(entries, id, static (arg, ids, token) => LoadBatchAsync(ids, token))""", Target(Typed, Batch, BatchWithArgument), false),
        ("""typed.GetOrAddAsync(entries, id, LoadBatchWithArgAsync, span)""", Target(Typed, Batch, BatchWithArgument, "TimeSpan"), false),
        ("""typed.GetOrAddAsync(entries, id, LoadBatchWithArgAsync, instant)""", Target(Typed, Batch, BatchWithArgument, "DateTimeOffset"), false),
        ("""cache.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), policy)""", Target(OwnerExtension, "ICache,CacheKey", OwnerAndArgument, "CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), span, policy)""", Target(OwnerExtension, "ICache,CacheKey", OwnerAndArgument, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), instant, policy)""", Target(OwnerExtension, "ICache,CacheKey", OwnerAndArgument, "DateTimeOffset,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), policy)""", Target(OwnerExtension, "ICache,CacheKeyHandler", OwnerAndArgument, "CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), span, policy)""", Target(OwnerExtension, "ICache,CacheKeyHandler", OwnerAndArgument, "TimeSpan,CachePolicy"), false),
        ("""cache.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), instant, policy)""", Target(OwnerExtension, "ICache,CacheKeyHandler", OwnerAndArgument, "DateTimeOffset,CachePolicy"), false),
        ("""typed.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), ct)""", Target(OwnerExtension, "ICache`1,CacheKey", OwnerAndArgument), false),
        ("""typed.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), span, ct)""", Target(OwnerExtension, "ICache`1,CacheKey", OwnerAndArgument, "TimeSpan"), false),
        ("""typed.GetOrAddAsync(key, id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), instant, ct)""", Target(OwnerExtension, "ICache`1,CacheKey", OwnerAndArgument, "DateTimeOffset"), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), ct)""", Target(OwnerExtension, "ICache`1,CacheKeyHandler", OwnerAndArgument), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), span, ct)""", Target(OwnerExtension, "ICache`1,CacheKeyHandler", OwnerAndArgument, "TimeSpan"), false),
        ("""typed.GetOrAddAsync($"key:{id}", id, id, static (owner, arg, token) => Task.FromResult<string?>(owner + arg), instant, ct)""", Target(OwnerExtension, "ICache`1,CacheKeyHandler", OwnerAndArgument, "DateTimeOffset"), false),
    ];

    private static readonly (string Call, string Target)[] ContextCalls =
    [
        ("""cache.GetOrAddAsync<string>(key, static (context, token) => Task.FromResult(context.Modified("value")), policy)""", Target(Untyped, CacheKey, "Func`3:GeneratorResult`1", "CachePolicy")),
        ("""cache.GetOrAddAsync<string, string>(key, id, static (state, context, token) => Task.FromResult(context.Modified(state)), policy: policy)""", Target(Untyped, CacheKey, "TState,Func`4:GeneratorResult`1", "CachePolicy")),
        ("""typed.GetOrAddAsync(key, static (context, token) => Task.FromResult(context.Modified("value")))""", Target(Typed, CacheKey, "Func`3:GeneratorResult`1")),
        ("""typed.GetOrAddAsync(key, id, static (state, context, token) => Task.FromResult(context.Modified(state)), ct)""", Target(Typed, CacheKey, "TState,Func`4:GeneratorResult`1")),
        ("""cache.GetOrAddAsync<string>($"key:{id}", RefreshAsync, policy)""", Target(Untyped, CacheKey, "Func`3:GeneratorResult`1", "CachePolicy")),
        ("""cache.GetOrAddAsync<string, string>($"key:{id}", id, RefreshStateAsync, policy)""", Target(Untyped, CacheKey, "TState,Func`4:GeneratorResult`1", "CachePolicy")),
        ("""typed.GetOrAddAsync($"key:{id}", RefreshAsync, ct)""", Target(Typed, CacheKey, "Func`3:GeneratorResult`1")),
        ("""typed.GetOrAddAsync($"key:{id}", id, RefreshStateAsync)""", Target(Typed, CacheKey, "TState,Func`4:GeneratorResult`1")),
    ];

    // Calls on a class receiver. An explicit capability leaves the class's own members; an implicit one competes with them.
    private static readonly (string Call, string Outcome)[] ConcreteCalls =
    [
        ("""explicitCache.GetOrAddAsync<string, string>(key, id, async delegate { await Task.Yield(); return default; }, policy, ct)""", Target("ExplicitCache", CacheKey, Stateful, "CachePolicy")),
        ("""explicitCache.GetOrAddAsync<string, string>(key, id, delegate { throw new InvalidOperationException(); }, policy, ct)""", Target("ExplicitCache", CacheKey, Stateful, "CachePolicy")),
        ("""explicitTyped.GetOrAddAsync(key, id, async delegate { await Task.Yield(); return default; }, ct)""", Target("TypedCache", CacheKey, Stateful)),
        ("""explicitTyped.GetOrAddAsync(key, id, delegate { throw new InvalidOperationException(); }, ct)""", Target("TypedCache", CacheKey, Stateful)),
        ("""implicitCache.GetOrAddAsync<string, string>(key, id, async delegate { await Task.Yield(); return default; }, policy, ct)""", Ambiguous),
        ("""implicitCache.GetOrAddAsync<string, string>(key, id, delegate { throw new InvalidOperationException(); }, policy, ct)""", Ambiguous),
        ("""implicitTyped.GetOrAddAsync(key, id, async delegate { await Task.Yield(); return default; }, ct)""", Target("ImplicitTypedCache", CacheKey, "TState,Func`4:GeneratorResult`1")),
        ("""implicitTyped.GetOrAddAsync(key, id, delegate { throw new InvalidOperationException(); }, ct)""", Target("ImplicitTypedCache", CacheKey, "TState,Func`4:GeneratorResult`1")),
    ];

    [Theory]
    [InlineData(LanguageVersion.CSharp12)]
    [InlineData(LanguageVersion.CSharp13)]
    public void Existing_GetOrAddAsync_calls_keep_their_overloads(LanguageVersion version)
    {
        var token = TestContext.Current.CancellationToken;
        var (model, calls, errors) = Compile(LegacyCalls.Select(row => row.Call), version);
        Assert.Equal(LegacyCalls.Length, calls.Length);
        Assert.Equal(version == LanguageVersion.CSharp12 ? LegacyCalls.Count(row => row.AmbiguousIn12) : 0, errors.Length);

        foreach (var (call, row) in calls.Zip(LegacyCalls))
        {
            var error = errors.Where(diagnostic => call.Span.Contains(diagnostic.Location.SourceSpan));
            if (row.AmbiguousIn12 && version == LanguageVersion.CSharp12)
            {
                Assert.Equal("CS0121", Assert.Single(error).Id);
            }
            else
            {
                Assert.Empty(error);
                Assert.Equal(row.Target, Describe(model.GetSymbolInfo(call, token).Symbol));
            }
        }
    }

    [Theory]
    [InlineData(LanguageVersion.CSharp12)]
    [InlineData(LanguageVersion.CSharp13)]
    public void Context_generators_bind_to_the_conditional_refresh_overloads(LanguageVersion version)
    {
        var token = TestContext.Current.CancellationToken;
        var (model, calls, errors) = Compile(ContextCalls.Select(row => row.Call), version);
        Assert.Empty(errors);
        Assert.Equal(ContextCalls.Select(row => row.Target), calls.Select(call => Describe(model.GetSymbolInfo(call, token).Symbol)));

        foreach (var call in calls)
        {
            var method = Assert.IsType<IMethodSymbol>(model.GetSymbolInfo(call, token).Symbol, exactMatch: false);
            var priority = Assert.Single(method.GetAttributes(), attribute => attribute.AttributeClass?.Name == "OverloadResolutionPriorityAttribute");
            Assert.Equal(-1, priority.ConstructorArguments[0].Value);
            if (method.ContainingType.Arity == 0)
            {
                var policy = Assert.Single(method.Parameters, parameter => parameter.Name == "policy");
                Assert.False(policy.IsOptional);
                Assert.Equal(NullableAnnotation.NotAnnotated, policy.NullableAnnotation);
            }
        }
    }

    [Theory]
    [InlineData(LanguageVersion.CSharp12)]
    [InlineData(LanguageVersion.CSharp13)]
    public void Class_receivers_keep_their_bindings_only_with_an_explicit_capability(LanguageVersion version)
    {
        var token = TestContext.Current.CancellationToken;
        var (model, calls, errors) = Compile(ConcreteCalls.Select(row => row.Call), version);
        Assert.Equal(ConcreteCalls.Count(row => row.Outcome == Ambiguous), errors.Length);
        Assert.Equal(
            ConcreteCalls.Select(row => row.Outcome),
            calls.Select(call => errors.FirstOrDefault(diagnostic => call.Span.Contains(diagnostic.Location.SourceSpan))?.Id ?? Describe(model.GetSymbolInfo(call, token).Symbol)));
    }

    private static (SemanticModel Model, InvocationExpressionSyntax[] Calls, Diagnostic[] Errors) Compile(IEnumerable<string> expressions, LanguageVersion version)
    {
        var body = string.Join("\n", expressions.Select(expression => $"        _ = {expression};"));
        var source = $$"""
            using System;
            using System.Collections.Generic;
            using System.Threading;
            using System.Threading.Tasks;
            using UiPath.Caching;

            public static class Caller
            {
                public static void Run(ICache cache, ICache<string> typed, CacheKey key, string id, CachePolicy policy,
                    KeyValuePair<CacheKey, string>[] entries, TimeSpan span, DateTimeOffset instant, CancellationToken ct,
                    ExplicitCache explicitCache, ImplicitCache implicitCache, ExplicitTypedCache explicitTyped, ImplicitTypedCache implicitTyped)
                {
            {{body}}
                }

                private static Task<string?> LoadAsync(CancellationToken token) => Task.FromResult<string?>(null);
                private static Task<string?> LoadStateAsync(string state, CancellationToken token) => Task.FromResult<string?>(state);
                private static Task<KeyValuePair<string, string?>[]> LoadBatchAsync(string[] ids, CancellationToken token) => Task.FromResult(Array.Empty<KeyValuePair<string, string?>>());
                private static Task<KeyValuePair<string, string?>[]> LoadBatchWithArgAsync(string arg, string[] ids, CancellationToken token) => LoadBatchAsync(ids, token);
                private static Task<GeneratorResult<string>> RefreshAsync(GeneratorContext<string> context, CancellationToken token) => Task.FromResult(context.Modified("value"));
                private static Task<GeneratorResult<string>> RefreshStateAsync(string state, GeneratorContext<string> context, CancellationToken token) => Task.FromResult(context.Modified(state));
            }

            public class ExplicitCache : IConditionalRefreshCache
            {
                public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default) => default;
                ValueTask<T?> IConditionalRefreshCache.GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy? policy, CancellationToken token) where T : default => default;
            }

            public class ImplicitCache : IConditionalRefreshCache
            {
                public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<T?>> generator, CachePolicy? policy, CancellationToken token = default) => default;
                public ValueTask<T?> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<T>, CancellationToken, Task<GeneratorResult<T>>> generator, CachePolicy? policy, CancellationToken token) => default;
            }

            public class TypedCache
            {
                public ValueTask<string?> GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<string?>> generator, CancellationToken token = default) => default;
            }

            public class ExplicitTypedCache : TypedCache, IConditionalRefreshCache<string>
            {
                ValueTask<string?> IConditionalRefreshCache<string>.GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator, CancellationToken token) => default;
            }

            public class ImplicitTypedCache : TypedCache, IConditionalRefreshCache<string>
            {
                public ValueTask<string?> GetOrAddAsync<TState>(CacheKey cacheKey, TState state, Func<TState, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator, CancellationToken token) => default;
            }
            """;
        var token = TestContext.Current.CancellationToken;
        var tree = CSharpSyntaxTree.ParseText(source, new CSharpParseOptions(version), cancellationToken: token);
        var compilation = CSharpCompilation.Create(
            "GetOrAddBindings",
            [tree],
            Verify.RuntimeReferences,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
        var calls = tree.GetRoot(token).DescendantNodes().OfType<InvocationExpressionSyntax>()
            .Where(call => call.Expression is MemberAccessExpressionSyntax { Name.Identifier.ValueText: "GetOrAddAsync" });
        return (compilation.GetSemanticModel(tree), [.. calls], [.. compilation.GetDiagnostics(token).Where(diagnostic => diagnostic.Severity == DiagnosticSeverity.Error)]);
    }

    private static string Target(string owner, string key, string generator, string optional = "") =>
        $"{owner}({key},{generator},{(optional.Length == 0 ? string.Empty : optional + ",")}CancellationToken)";

    private static string Describe(ISymbol? symbol)
    {
        var method = Assert.IsType<IMethodSymbol>(symbol, exactMatch: false);
        var definition = (method.ReducedFrom ?? method).OriginalDefinition;
        return $"{definition.ContainingType.MetadataName}({string.Join(",", definition.Parameters.Select(parameter => TypeName(parameter.Type)))})";
    }

    private static string TypeName(ITypeSymbol type) => type switch
    {
        IArrayTypeSymbol array => array.ElementType.MetadataName + "[]",
        INamedTypeSymbol { Name: "Func", TypeArguments: [.., INamedTypeSymbol { Name: "Task", TypeArguments: [INamedTypeSymbol { Name: "GeneratorResult" } value] }] } => $"{type.MetadataName}:{value.MetadataName}",
        _ => type.MetadataName,
    };
}
