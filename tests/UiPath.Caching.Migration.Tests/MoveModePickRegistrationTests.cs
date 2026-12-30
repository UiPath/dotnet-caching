using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class MoveModePickRegistrationTests
{
    private const string Group = "g1";
    private const string Library = "lib:";
    private const string Section = "Router";
    private const string App = "svc";

    private static readonly IConfiguration Configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = App, [Section + ":KeyNamespace"] = App, ["Other:KeyNamespace"] = App, ["Other:Redis:FormatNegotiation:LivenessWindow"] = "00:03:00" }).Build();

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly MoveRecordServer _source;
    private readonly MoveRecordServer _destination;

    public MoveModePickRegistrationTests()
    {
        _source = new MoveRecordServer(_clock);
        _destination = new MoveRecordServer(_clock);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_router_registered_with_the_picked_move_is_accepted()
    {
        await using var keyMove = await KeyMovePickAsync();
        await using var instanceMove = await InstanceMovePickAsync();

        Registering(router => router.UseMoveModePick(keyMove).UseKeyMove(Stages(), Moves(Library))).Should().NotThrow();
        Registering(router => router.UseMoveModePick(instanceMove).UseInstanceMove(Options(), Moves(Library))).Should().NotThrow();
    }

    [Fact]
    public async Task A_router_registered_with_the_other_move_is_refused()
    {
        await using var keyMove = await KeyMovePickAsync();
        await using var instanceMove = await InstanceMovePickAsync();

        Registering(router => router.UseMoveModePick(keyMove).UseInstanceMove(Options(), Moves(Library)))
            .Should().Throw<InvalidOperationException>().WithMessage("The move mode pick is KeyMove, but the router is registered with UseInstanceMove.");
        Registering(router => router.UseMoveModePick(instanceMove).UseKeyMove(Stages(), Moves(Library)))
            .Should().Throw<InvalidOperationException>().WithMessage("The move mode pick is InstanceMove, but the router is registered with UseKeyMove.");
        Registering(router => router.UseMoveModePick(keyMove))
            .Should().Throw<InvalidOperationException>().WithMessage("*registers no move*");
    }

    [Theory]
    [InlineData("section", "*Separator or Redis:FormatNegotiation*")]
    [InlineData("prefix", "*library key prefix*")]
    [InlineData("source", "*source of the instance move*")]
    [InlineData("destination", "*destination of the instance move*")]
    [InlineData("groups", "*group list of the instance move*")]
    public async Task A_router_registered_with_other_values_than_the_pick_read_by_is_refused(string other, string message)
    {
        await using var pick = await InstanceMovePickAsync();
        var options = other switch
        {
            "source" => Options(source: Connector()),
            "destination" => Options(destination: Connector()),
            "groups" => Options(groups: ["g2"]),
            _ => Options(),
        };

        var register = Registering(router => router.UseMoveModePick(pick).UseInstanceMove(options, Moves(other == "prefix" ? "other:" : Library, options.Groups[0])), other == "section" ? "Other" : Section, options.Groups[0]);

        register.Should().Throw<InvalidOperationException>().WithMessage(message);
    }

    [Fact]
    public async Task A_router_takes_one_pick()
    {
        await using var pick = await KeyMovePickAsync();

        FluentActions.Invoking(() => new RouterBuilder().UseMoveModePick(pick).UseMoveModePick(pick)).Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData("other", false)]
    [InlineData("SVC", true)]
    public async Task A_router_of_an_application_with_another_claim_name_is_not_created(string application, bool accepted)
    {
        await using var pick = await KeyMovePickAsync();

        var check = () => pick.RequireRunning(application);

        if (accepted)
        {
            check.Should().NotThrow();
        }
        else
        {
            check.Should().Throw<InvalidOperationException>().WithMessage("*KeyNamespace*");
        }
    }

    [Fact]
    public async Task A_container_whose_application_has_another_claim_name_creates_no_router()
    {
        var services = Services();
        await using var pick = await KeyMovePickAsync("other");
        Register(services, router => router.UseMoveModePick(pick).UseKeyMove(Stages(), Moves(Library)), Section);
        await using var provider = services.BuildServiceProvider();

        FluentActions.Invoking(provider.GetRequiredService<IRouter>).Should().Throw<InvalidOperationException>().WithMessage("*another KeyNamespace*");
    }

    private static Action Registering(Action<RouterBuilder> move, string section = Section, string group = Group) => () => Register(Services(), move, section, group);

    private static ServiceCollection Services()
    {
        var services = new ServiceCollection();
        services.AddLogging().AddCaching(Configuration, builder => builder.AddRedisConnection().AddRedis());
        return services;
    }

    private static void Register(IServiceCollection services, Action<RouterBuilder> move, string section, string group = Group) =>
        services.AddCachingRouter(
            Configuration,
            router => move(router.UseLibraryWhen((_, _) => ValueTask.FromResult(true)).Add(new RouterCacheRegistration<Item> { Name = "items", Group = group, WithoutSource = true, RedisKey = key => key })),
            section);

    private static Action<KeyMoveBuilder> Moves(string prefix, string group = Group) => moves =>
    {
        moves.UseLibraryKeyPrefix(prefix).AddGroup(group);
        moves.AddCache(new KeyMoveCacheRegistration
        {
            Name = "items",
            Group = group,
            AcceptRefill = true,
            InPlacePattern = "items:*",
            ParseInPlaceKey = key => key,
            StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix + "n", "items"),
        });
    };

    private static IntFlagStageSource Stages() => new((_, _, _) => ValueTask.FromResult(0));

    private static IRedisConnector Connector() => InterceptingProxy.Wrap<IRedisConnector>(null!, (_, _) => null);

    private InstanceMoveOptions Options(IRedisConnector? source = null, IRedisConnector? destination = null, string[]? groups = null) => new()
    {
        Source = source ?? _source.Connector,
        Destination = destination ?? _destination.Connector,
        StageSource = Stages(),
        Groups = groups ?? [Group],
        ClockRegressionBound = TimeSpan.Zero,
    };

    private Task<MoveModePick> KeyMovePickAsync(string keyNamespace = App) => MoveModePick.StartAsync(PickOptions(destination: null, keyNamespace), Ct);

    private Task<MoveModePick> InstanceMovePickAsync()
    {
        _source.Set(new MoveKeyNames(string.Empty, Library, cluster: false).Claim(App), "im:" + Group, $"{ClaimGrammar.Open}|{new string('a', 32)}|inst|");
        return MoveModePick.StartAsync(PickOptions(_destination.Connector), Ct);
    }

    private MoveModePickOptions PickOptions(IRedisConnector? destination, string keyNamespace = App) => new()
    {
        Source = _source.Connector,
        Destination = destination,
        Groups = [Group],
        KeyNamespace = keyNamespace,
        LibraryKeyPrefix = Library,
        SectionName = Section,
        TimeProvider = _clock,
    };
}
