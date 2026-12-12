namespace UiPath.Caching.Redis;

public static class ReservedRedisKeyspaceExtensions
{
    private const string DistributedCacheOwner = "AddDistributedCache";

    extension(IServiceCollection services)
    {
        /// <summary>Declares a keyspace this package occupies; call it from the package's own builder extension. The keyspace is one segment of letters and digits. A different owner already on it is rejected, a repeat by the same owner is ignored, and comparison is case-insensitive because the key strategy lowercases. <paramref name="owner"/> is matched exactly, so qualify it with the package name.</summary>
        public IServiceCollection ReserveRedisKeyspace(string keyspace, string owner)
        {
            ArgumentNullException.ThrowIfNull(services);
            ArgumentNullException.ThrowIfNull(keyspace);
            ArgumentNullException.ThrowIfNull(owner);
            return services.Reserve(new ReservedRedisKeyspace(keyspace, owner));
        }

        /// <summary>Reserves the keyspace <c>AddDistributedCache</c> takes with its differentiator, marked by type rather than by owner, which is display text a caller could imitate.</summary>
        internal IServiceCollection ReserveDistributedCacheRedisKeyspace(string differentiator) =>
            services.Reserve(new ReservedRedisKeyspace(differentiator, DistributedCacheOwner, isDistributedCache: true));

        /// <summary>The declarations made so far. Only instance registrations are visible before the container exists, so a reservation added any other way would be enforced at resolution but not at registration.</summary>
        internal IEnumerable<IReservedRedisKeyspace> ReservedRedisKeyspaces()
        {
            foreach (var descriptor in services.Where(d => d.ServiceType == typeof(IReservedRedisKeyspace)))
            {
                yield return descriptor.ImplementationInstance as ReservedRedisKeyspace ?? throw Unsupported();
            }
        }

        /// <summary>Whether <c>AddDistributedCache</c> already took a keyspace, enabled or not.</summary>
        internal bool HasDistributedCacheRedisKeyspace() =>
            services.ReservedRedisKeyspaces().ToList().Exists(reserved => reserved.IsDistributedCache());

        private IServiceCollection Reserve(ReservedRedisKeyspace reservation)
        {
            // Materialized, so every descriptor is validated even when the match is found early.
            var reserved = services.ReservedRedisKeyspaces().ToList();
            if (reserved.FirstOrDefault(r => r.Covers(reservation.Keyspace)) is { } taken)
            {
                if (string.Equals(taken.Owner, reservation.Owner, StringComparison.Ordinal)
                    && taken.IsDistributedCache() == reservation.IsDistributedCache)
                {
                    return services;
                }

                throw new InvalidOperationException(KeyspaceCollisionMessage(taken, reservation));
            }

            services.AddSingleton<IReservedRedisKeyspace>(reservation);
            return services;
        }
    }

    extension(IEnumerable<IReservedRedisKeyspace> reserved)
    {
        /// <summary>Reservations that reached the container any other way, which the registration-time check never saw.</summary>
        internal IEnumerable<IReservedRedisKeyspace> Validated() =>
            reserved.Select(r => r as ReservedRedisKeyspace ?? throw Unsupported());

        /// <summary>The separator is only known once options bind, so this is where one keyspace containing another is caught: with separator <c>'x'</c>, <c>"a"</c> and <c>"axb"</c> render the same key from <c>"bxk"</c> and <c>"k"</c>.</summary>
        internal IReadOnlyList<IReservedRedisKeyspace> ValidatedFor(
    char separator)
        {
            var all = reserved.Validated().ToList();
            foreach (var outer in all)
            {
                var nested = all.Find(other => !ReferenceEquals(other, outer)
                    && other.Keyspace.StartsWith(outer.Keyspace + separator, StringComparison.OrdinalIgnoreCase));
                if (nested is not null)
                {
                    throw new InvalidOperationException(
                        $"The Redis keyspace '{nested.Keyspace}' reserved by {nested.Owner} sits inside '{outer.Keyspace}' reserved by {outer.Owner} under the configured separator '{separator}', so the two would render the same key from different cache keys. Choose keyspaces that do not nest, or a separator that does not appear in them.");
                }
            }

            return all;
        }
    }

    extension(IReservedRedisKeyspace reserved)
    {
        internal bool Covers(string keyspace) =>
        string.Equals(reserved.Keyspace, keyspace, StringComparison.OrdinalIgnoreCase);

        internal bool IsDistributedCache() =>
            reserved is ReservedRedisKeyspace { IsDistributedCache: true };
    }

    private static InvalidOperationException Unsupported() =>
        new("An IReservedRedisKeyspace is registered by something other than IServiceCollection.ReserveRedisKeyspace(keyspace, owner) — from a factory, an implementation type, or a custom implementation. Reservations made that way are invisible to the registration-time keyspace check, so they cannot be checked against each other. Register it with ReserveRedisKeyspace instead.");

    /// <summary>Names the differentiator when the distributed cache is one of the two sides, since that is the value the reader can change.</summary>
    private static string KeyspaceCollisionMessage(IReservedRedisKeyspace taken, ReservedRedisKeyspace wanted)
    {
        if (wanted.IsDistributedCache)
        {
            return $"UiPathDistributedCacheOptions.RedisKeyDifferentiator '{wanted.Keyspace}' is the Redis keyspace reserved by {taken.Owner}, which would put the distributed cache in the same Redis keyspace. Choose another value.";
        }

        if (taken.IsDistributedCache())
        {
            return $"UiPathDistributedCacheOptions.RedisKeyDifferentiator '{taken.Keyspace}' is the Redis keyspace reserved by {wanted.Owner}, which would put the distributed cache in the same Redis keyspace. Choose another value.";
        }

        return $"{wanted.Owner} reserves the Redis keyspace '{wanted.Keyspace}', which {taken.Owner} already occupies. Two packages cannot share one keyspace: their keys would collide on Redis.";
    }
}
