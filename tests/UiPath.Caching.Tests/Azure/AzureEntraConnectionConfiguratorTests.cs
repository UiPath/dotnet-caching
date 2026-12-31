using System.Buffers.Text;
using System.Text;
using Azure.Core;
using Azure.Identity;
using StackExchange.Redis;
using UiPath.Caching.Azure;

namespace UiPath.Caching.Tests.Azure;

public class AzureEntraConnectionConfiguratorTests
{

    private enum CredentialFactoryCall
    {
        None,
        Default,
        ManagedIdentityClientId,
        ManagedIdentityOptions,
    }

    [Fact]
    public async Task ConfigureAsync_EnablesSsl_ByDefault()
    {
        var sut = Create(new AzureEntraOptions());
        var config = new ConfigurationOptions();

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Ssl.Should().BeTrue();
        sut.Applied.Should().BeTrue();
        sut.SslAtApplyTime.Should().BeTrue();
    }

    [Fact]
    public async Task ConfigureAsync_DoesNotForceSsl_WhenRequireSslIsFalse()
    {
        var sut = Create(new AzureEntraOptions { RequireSsl = false });
        var config = new ConfigurationOptions();

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Ssl.Should().BeFalse();
    }

    [Fact]
    public async Task ConfigureAsync_EnablesResp3_ByDefault()
    {
        var sut = Create(new AzureEntraOptions());
        var config = new ConfigurationOptions();

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Protocol.Should().Be(RedisProtocol.Resp3);
    }

    [Theory]
    [InlineData("cache.westeurope.redis.azure.net:10000")]
    [InlineData("cache.redis.cache.windows.net:6380")]
    public async Task ConfigureAsync_signs_in_with_the_token_on_RESP3(string endpoint)
    {
        var token = TokenOf("5c7b2f0e-0000-4000-8000-000000000001");
        var sut = new AzureEntraConnectionConfigurator(Options.Create(new AzureEntraOptions { Credential = new TokenOnlyCredential(token) }));
        var config = ConfigurationOptions.Parse(endpoint);

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Defaults.User.Should().Be("5c7b2f0e-0000-4000-8000-000000000001");
        config.Defaults.Password.Should().Be(token);
        config.Protocol.Should().Be(RedisProtocol.Resp3);
        config.Ssl.Should().BeTrue();
    }

    [Fact]
    public async Task ConfigureAsync_DoesNotSetProtocol_WhenRequireResp3IsFalse()
    {
        var sut = Create(new AzureEntraOptions { RequireResp3 = false });
        var config = new ConfigurationOptions();

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Protocol.Should().BeNull();
    }

    [Fact]
    public async Task ConfigureAsync_DoesNotOverrideExplicitProtocol()
    {
        var sut = Create(new AzureEntraOptions());
        var config = new ConfigurationOptions { Protocol = RedisProtocol.Resp2 };

        await sut.ConfigureAsync(config, TestContext.Current.CancellationToken);

        config.Protocol.Should().Be(RedisProtocol.Resp2);
    }

    [Fact]
    public async Task ConfigureAsync_UsesProvidedCredential()
    {
        var credential = new FakeCredential();
        var factory = new CapturingCredentialFactory(new FakeCredential());
        var sut = Create(new AzureEntraOptions { Credential = credential }, factory);

        await sut.ConfigureAsync(new ConfigurationOptions(), TestContext.Current.CancellationToken);

        sut.CapturedCredential.Should().BeSameAs(credential);
        factory.CallCount.Should().Be(0);
    }

    [Fact]
    public async Task ConfigureAsync_UsesManagedIdentityClientId()
    {
        var credential = new FakeCredential();
        var factory = new CapturingCredentialFactory(credential);
        var sut = Create(new AzureEntraOptions { ManagedIdentityClientId = "managed-identity-client-id" }, factory);

        await sut.ConfigureAsync(new ConfigurationOptions(), TestContext.Current.CancellationToken);

        sut.CapturedCredential.Should().BeSameAs(credential);
        factory.Call.Should().Be(CredentialFactoryCall.ManagedIdentityClientId);
        factory.ClientId.Should().Be("managed-identity-client-id");
    }

    [Fact]
    public async Task ConfigureAsync_UsesManagedIdentityOptions()
    {
        var options = new ManagedIdentityCredentialOptions
        {
            AuthorityHost = AzureAuthorityHosts.AzureGovernment,
        };
        var credential = new FakeCredential();
        var factory = new CapturingCredentialFactory(credential);
        var sut = Create(new AzureEntraOptions { ManagedIdentityOptions = options }, factory);

        await sut.ConfigureAsync(new ConfigurationOptions(), TestContext.Current.CancellationToken);

        sut.CapturedCredential.Should().BeSameAs(credential);
        factory.Call.Should().Be(CredentialFactoryCall.ManagedIdentityOptions);
        factory.Options.Should().BeSameAs(options);
    }

    [Fact]
    public async Task ConfigureAsync_ManagedIdentityOptions_TakePrecedenceOverClientId()
    {
        var options = new ManagedIdentityCredentialOptions
        {
            AuthorityHost = AzureAuthorityHosts.AzureGovernment,
        };
        var credential = new FakeCredential();
        var factory = new CapturingCredentialFactory(credential);
        var sut = Create(new AzureEntraOptions
        {
            ManagedIdentityClientId = "managed-identity-client-id",
            ManagedIdentityOptions = options,
        },
        factory);

        await sut.ConfigureAsync(new ConfigurationOptions(), TestContext.Current.CancellationToken);

        sut.CapturedCredential.Should().BeSameAs(credential);
        factory.Call.Should().Be(CredentialFactoryCall.ManagedIdentityOptions);
        factory.Options.Should().BeSameAs(options);
        factory.ClientId.Should().BeNull();
    }

    [Fact]
    public async Task ConfigureAsync_FallsBackToDefaultAzureCredential()
    {
        var credential = new FakeCredential();
        var factory = new CapturingCredentialFactory(credential);
        var sut = Create(new AzureEntraOptions(), factory);

        await sut.ConfigureAsync(new ConfigurationOptions(), TestContext.Current.CancellationToken);

        sut.CapturedCredential.Should().BeSameAs(credential);
        factory.Call.Should().Be(CredentialFactoryCall.Default);
    }

    [Fact]
    public void AzureEntraCredentialFactory_CreatesExpectedCredentialTypes()
    {
        var factory = AzureEntraCredentialFactory.Instance;

        factory.CreateDefaultCredential().Should().BeOfType<DefaultAzureCredential>();
        factory.CreateManagedIdentityCredential("managed-identity-client-id").Should().BeOfType<ManagedIdentityCredential>();
        factory.CreateManagedIdentityCredential(new ManagedIdentityCredentialOptions()).Should().BeOfType<ManagedIdentityCredential>();
    }

    private static CapturingConfigurator Create(AzureEntraOptions options, IAzureEntraCredentialFactory? credentialFactory = null)
    {
        var configuredOptions = Options.Create(options);
        return credentialFactory is null
            ? new CapturingConfigurator(configuredOptions)
            : new CapturingConfigurator(configuredOptions, credentialFactory);
    }

    // An unsigned token: the sign-in reads the object ID from it as the user name, and only the server checks a signature.
    private static string TokenOf(string objectId) =>
        $"{Base64Url.EncodeToString("""{"alg":"none","typ":"JWT"}"""u8)}.{Base64Url.EncodeToString(Encoding.UTF8.GetBytes($$"""{"oid":"{{objectId}}"}"""))}.";

    private sealed class CapturingConfigurator : AzureEntraConnectionConfigurator
    {
        public CapturingConfigurator(IOptions<AzureEntraOptions> options)
            : base(options)
        {
        }

        public CapturingConfigurator(IOptions<AzureEntraOptions> options, IAzureEntraCredentialFactory credentialFactory)
            : base(options, credentialFactory)
        {
        }

        public bool Applied { get; private set; }
        public bool SslAtApplyTime { get; private set; }
        public TokenCredential? CapturedCredential { get; private set; }

        protected override Task ApplyAzureAuthenticationAsync(ConfigurationOptions configuration, TokenCredential credential)
        {
            Applied = true;
            SslAtApplyTime = configuration.Ssl;
            CapturedCredential = credential;
            return Task.CompletedTask;
        }
    }

    private sealed class CapturingCredentialFactory(TokenCredential credential) : IAzureEntraCredentialFactory
    {
        public CredentialFactoryCall Call { get; private set; }
        public int CallCount { get; private set; }
        public string? ClientId { get; private set; }
        public ManagedIdentityCredentialOptions? Options { get; private set; }

        public TokenCredential CreateDefaultCredential()
        {
            CallCount++;
            Call = CredentialFactoryCall.Default;
            return credential;
        }

        public TokenCredential CreateManagedIdentityCredential(string clientId)
        {
            CallCount++;
            Call = CredentialFactoryCall.ManagedIdentityClientId;
            ClientId = clientId;
            return credential;
        }

        public TokenCredential CreateManagedIdentityCredential(ManagedIdentityCredentialOptions options)
        {
            CallCount++;
            Call = CredentialFactoryCall.ManagedIdentityOptions;
            Options = options;
            return credential;
        }
    }

    private sealed class TokenOnlyCredential(string token) : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) => new(token, new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero));

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => new(GetToken(requestContext, cancellationToken));
    }

    private sealed class FakeCredential : TokenCredential
    {
        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) => default;

        public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) => default;
    }
}
