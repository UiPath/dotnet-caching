namespace UiPath.Caching.KeyMove;

/// <summary>What one pass did.</summary>
/// <param name="Confirming">The pass was a confirming pass.</param>
/// <param name="Counted">The pass began after every node acknowledged the state, so it can stand for the drain.</param>
/// <param name="Moved">Keys whose source copy the pass deleted.</param>
/// <param name="Failed">Keys the pass could not settle; any makes the pass unclean.</param>
/// <param name="Differs">The failed keys whose destination holds another value than the source; both copies stay.</param>
/// <param name="HashRefused">The failed keys that are hashes too large to copy or holding a field TTL; they stay on their side.</param>
internal sealed record InstanceMoverPass(bool Confirming, bool Counted, int Restarts, long Moved, long Failed, long Differs = 0, long HashRefused = 0);
