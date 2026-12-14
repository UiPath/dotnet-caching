using System.Reflection;
using UiPath.Caching.Tests;

namespace UiPath.Caching.Migration.Tests;

public sealed class TestProcessTests
{
    private const int ThreadPoolFloor = 64;

    [Fact]
    public void The_test_assembly_keeps_running_tests_reachable() =>
        typeof(TestProcessTests).Assembly.GetCustomAttributes<KeepRunningTestsReachableAttribute>().Should().ContainSingle();

    [Fact]
    public void The_test_process_raises_the_thread_pool_floor()
    {
        ThreadPool.GetMinThreads(out var worker, out var completion);

        worker.Should().BeGreaterThanOrEqualTo(ThreadPoolFloor);
        completion.Should().BeGreaterThanOrEqualTo(ThreadPoolFloor);
    }
}
