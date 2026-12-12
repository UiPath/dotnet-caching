using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Registers the mover's pace: one rate for the process, so the node's cap holds across groups, and the checked options.</summary>
internal static class MoverRateServices
{
    extension(IServiceCollection services)
    {
        /// <summary>Registers <see cref="AimdMoveRate"/> as the one <see cref="IMoveRate"/> singleton over the process's <see cref="IScanUnits"/>, with its rates bound from <paramref name="rates"/> when given.</summary>
        public IServiceCollection AddMoverRate(IConfiguration? rates = null)
        {
            ArgumentNullException.ThrowIfNull(services);
            services.AddOptions<KeyMoveMoverOptions>().ValidateOnStart();
            if (rates is not null)
            {
                services.Configure<KeyMoveMoverOptions>(rates.Bind);
                services.AddSingleton<IOptionsChangeTokenSource<KeyMoveMoverOptions>>(new ReloadSource(rates));
            }

            services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<KeyMoveMoverOptions>, KeyMoveMoverOptionsValidator>());
            services.TryAddSingleton<TimeProvider>(TimeProvider.System);
            services.TryAddSingleton(sp => AimdMoveRate.CreateDefault(sp.GetRequiredService<IScanUnits>(), sp.GetRequiredService<IOptionsMonitor<KeyMoveMoverOptions>>(), sp.GetRequiredService<TimeProvider>()));
            services.TryAddSingleton<IMoveRate>(sp => sp.GetRequiredService<AimdMoveRate>());
            return services;
        }
    }

    // A reload of the section makes the options monitor read the rates again.
    private sealed class ReloadSource(IConfiguration rates) : IOptionsChangeTokenSource<KeyMoveMoverOptions>
    {
        public string Name => Options.DefaultName;

        public IChangeToken GetChangeToken() => rates.GetReloadToken();
    }
}
