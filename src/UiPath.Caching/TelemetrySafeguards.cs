using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

/// <summary>Telemetry calls that never throw at the caller, so the work around them carries on.</summary>
internal static class TelemetrySafeguards
{
    extension(ICachingTelemetryProvider? telemetryProvider)
    {
        /// <summary>False for no provider, or one that reports nothing would be recorded; a provider that cannot tell is assumed to be listening.</summary>
        public bool IsListening() =>
            telemetryProvider is not null && (telemetryProvider is not ITelemetryListening listening || listening.IsListening);
    }

    extension<THandler>(THandler? handlers) where THandler : Delegate
    {
        /// <summary>Invokes each subscriber separately, so one that throws does not cost the rest theirs.</summary>
        public void TryRaise(ICachingTelemetryProvider telemetryProvider, Action<THandler> raise)
        {
            if (handlers is null)
            {
                return;
            }

            foreach (var handler in handlers.GetInvocationList())
            {
                try
                {
                    raise((THandler)handler);
                }
                catch (Exception ex)
                {
                    // Subscribers re-subscribe from these handlers, so stopping at the first throw detaches the rest.
                    telemetryProvider.TryTrackException(ex);
                }
            }
        }
    }

    extension(ICachingTelemetryProvider telemetryProvider)
    {
        /// <summary>Records an event, reporting a sink that refuses rather than abandoning what follows.</summary>
        public bool TryTrackEvent(string eventName, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
            try
            {
                telemetryProvider.TrackEvent(eventName, properties, metrics);
                return true;
            }
            catch (Exception ex)
            {
                telemetryProvider.TryTrackException(ex);
                return false;
            }
        }

        /// <summary>Reports a caught failure; a sink that refuses it leaves nowhere else to put it.</summary>
        public void TryTrackException(Exception ex, TelemetryTags<string> properties = default)
        {
            try
            {
                telemetryProvider.TrackException(ex, properties);
            }
            catch (Exception)
            {
                // Rethrowing would put it back on the path the caller's catch exists to keep clear, and there is no second sink.
            }
        }
    }
}
