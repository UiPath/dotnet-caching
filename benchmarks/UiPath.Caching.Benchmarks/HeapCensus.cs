using System.Reflection;
using System.Runtime.InteropServices;

namespace UiPath.Caching.Benchmarks;

/// <summary>Counts the objects reachable from a set of roots, by type, with the bytes each takes on the heap. Two counts around a change tell what the change keeps alive, object by object.</summary>
internal static class HeapCensus
{
    private static readonly Dictionary<Type, FieldInfo[]> Fields = [];

    public static Dictionary<Type, (long Count, long Bytes)> Take(params object[] roots)
    {
        var seen = new HashSet<object>(ReferenceEqualityComparer.Instance);
        var pending = new Stack<object>();
        var census = new Dictionary<Type, (long Count, long Bytes)>();
        foreach (var root in roots)
        {
            Push(root, seen, pending);
        }

        while (pending.TryPop(out var item))
        {
            var type = item.GetType();
            var (count, bytes) = census.GetValueOrDefault(type);
            census[type] = (count + 1, bytes + SizeOf(item, type));
            Walk(item, type, seen, pending);
        }

        return census;
    }

    /// <summary>The types whose count moved by at least <paramref name="floor"/> between two counts, largest first, and the bytes of every type that moved.</summary>
    public static (List<(Type Type, long Count, long Bytes)> Moved, long Bytes) Difference(Dictionary<Type, (long Count, long Bytes)> before, Dictionary<Type, (long Count, long Bytes)> after, long floor)
    {
        var moved = new List<(Type, long, long)>();
        long total = 0;
        foreach (var (type, (count, bytes)) in after)
        {
            var (countBefore, bytesBefore) = before.GetValueOrDefault(type);
            total += bytes - bytesBefore;
            if (count - countBefore >= floor)
            {
                moved.Add((type, count - countBefore, bytes - bytesBefore));
            }
        }

        foreach (var (type, (_, bytes)) in before)
        {
            if (!after.ContainsKey(type))
            {
                total -= bytes;
            }
        }

        moved.Sort(static (a, b) => b.Item3.CompareTo(a.Item3));
        return (moved, total);
    }

    private static void Walk(object item, Type type, HashSet<object> seen, Stack<object> pending)
    {
        if (item is string || Opaque(type))
        {
            return;
        }

        if (item is Array array)
        {
            var element = type.GetElementType()!;
            if (!HoldsReferences(element))
            {
                return;
            }

            foreach (var each in array)
            {
                Visit(each, element, seen, pending);
            }

            return;
        }

        if (item is Delegate)
        {
            // The target and the invocation list are what a delegate keeps alive; its method is the runtime's.
            Visit(typeof(Delegate).GetField("_target", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(item), typeof(object), seen, pending);
            Visit(typeof(MulticastDelegate).GetField("_invocationList", BindingFlags.Instance | BindingFlags.NonPublic)?.GetValue(item), typeof(object), seen, pending);
            return;
        }

        foreach (var field in FieldsOf(type))
        {
            Visit(field.GetValue(item), field.FieldType, seen, pending);
        }
    }

    private static void Visit(object? value, Type declared, HashSet<object> seen, Stack<object> pending)
    {
        if (value is null)
        {
            return;
        }

        if (declared.IsValueType)
        {
            // A struct lives in its holder: only what it refers to is counted. Reflection hands it over boxed, and the box is not on the heap being counted.
            foreach (var field in FieldsOf(value.GetType()))
            {
                Visit(field.GetValue(value), field.FieldType, seen, pending);
            }

            return;
        }

        Push(value, seen, pending);
    }

    private static void Push(object value, HashSet<object> seen, Stack<object> pending)
    {
        if (seen.Add(value))
        {
            pending.Push(value);
        }
    }

    /// <summary>The runtime's own graphs: types, members, assemblies and threads lead to everything loaded, none of it kept by a cache entry.</summary>
    private static bool Opaque(Type type) =>
        typeof(MemberInfo).IsAssignableFrom(type) || typeof(Assembly).IsAssignableFrom(type) || typeof(Module).IsAssignableFrom(type)
        || type == typeof(Thread) || type == typeof(Pointer) || typeof(WeakReference).IsAssignableFrom(type)
        || (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(WeakReference<>));

    private static bool HoldsReferences(Type type)
    {
        if (type.IsPrimitive || type.IsEnum || type.IsPointer || type.IsFunctionPointer || type.IsByRef)
        {
            return false;
        }

        return !type.IsValueType || FieldsOf(type).Length > 0;
    }

    private static FieldInfo[] FieldsOf(Type type)
    {
        if (Fields.TryGetValue(type, out var known))
        {
            return known;
        }

        // Set first, so a struct that holds its own type through a field of a generic does not recurse without end.
        Fields[type] = [];
        var fields = new List<FieldInfo>();
        for (var current = type; current is not null && current != typeof(object); current = current.BaseType)
        {
            foreach (var field in current.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                if (HoldsReferences(field.FieldType))
                {
                    fields.Add(field);
                }
            }
        }

        return Fields[type] = [.. fields];
    }

    /// <summary>The bytes the object takes on the heap, header included: the base size of its type, plus the elements of an array or the characters of a string, rounded up to a pointer.</summary>
    private static long SizeOf(object item, Type type)
    {
        // The method table starts with the component size in its low 16 bits, then the base size.
        var table = type.TypeHandle.Value;
        long size = Marshal.ReadInt32(table, 4);
        if (item is string text)
        {
            size += 2L * text.Length;
        }
        else if (item is Array array)
        {
            size += (long)(ushort)Marshal.ReadInt16(table) * array.LongLength;
        }

        return (size + IntPtr.Size - 1) & ~(IntPtr.Size - 1L);
    }
}
