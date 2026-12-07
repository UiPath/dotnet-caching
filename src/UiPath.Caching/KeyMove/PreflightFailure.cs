namespace UiPath.Caching.KeyMove;

/// <param name="Code"><c>replica_unhealthy</c>, <c>replicas_unknown</c>, <c>replicas_mismatch</c>, <c>wait_unavailable</c>, <c>scripts_unsupported</c>, <c>source_layout_requires_scripts</c>, <c>source_layout_invalid</c>, <c>clock_skew</c>, <c>eviction_policy</c>, <c>eviction_policy_mismatch</c> or <c>eviction_policy_unknown</c>.</param>
internal sealed record PreflightFailure(string Code, string Detail);
