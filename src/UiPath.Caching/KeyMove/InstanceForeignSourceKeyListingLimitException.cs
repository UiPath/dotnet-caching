using System.Globalization;

namespace UiPath.Caching.KeyMove;

internal sealed class InstanceForeignSourceKeyListingLimitException(long limit) :
    InvalidOperationException(string.Create(CultureInfo.InvariantCulture, $"foreign_source_key_listing_budget_exceeded:limit_bytes={limit}"));
