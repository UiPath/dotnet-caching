using System.Reflection;
using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>ROLE replies built through the client's internal constructors, for fake servers.</summary>
internal static class FakeRoles
{
    public static Role Master(int replicas) => Master(0, [.. Enumerable.Range(6380, replicas).Select(port => (port, 0L))]);

    public static Role Master(long offset, params (int Port, long Offset)[] replicas)
    {
        var list = replicas.Select(replica => (Role.Master.Replica)Create(typeof(Role.Master.Replica), "r", replica.Port, replica.Offset)).ToList();
        return (Role)Create(typeof(Role.Master), offset, (ICollection<Role.Master.Replica>)list);
    }

    public static Role Unknown() => (Role)Create(typeof(Role.Unknown), "slave");

    private static object Create(Type type, params object[] args) =>
        Activator.CreateInstance(type, BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public, null, args, null)!;
}
