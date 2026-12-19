global using System.Diagnostics.CodeAnalysis;
global using Microsoft.Extensions.Caching.Memory;
global using Microsoft.Extensions.DependencyInjection;
global using Microsoft.Extensions.DependencyInjection.Extensions;
global using Microsoft.Extensions.Logging;
global using Microsoft.Extensions.Logging.Abstractions;
global using Microsoft.Extensions.Options;
global using UiPath.Caching.Policies;
global using UiPath.Caching.Redis;
global using UiPath.Caching.Telemetry;

[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("UiPath.Caching.Tests")]
[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("UiPath.Caching.Migration")]
[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("UiPath.Caching.Migration.Tests")]
