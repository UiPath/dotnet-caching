using BenchmarkDotNet.Running;
using UiPath.Caching.BaselineBenchmarks;

BenchmarkSwitcher.FromAssembly(typeof(SteadyStateBenchmark).Assembly).Run(args);
