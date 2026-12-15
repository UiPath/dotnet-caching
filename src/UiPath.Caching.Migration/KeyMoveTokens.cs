using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed class KeyMoveTokens(KeyMoveAdvertTokens keyMoveTokens, Func<string, bool> formatSettled) : IAdvertisementTokens
{
    public void AddTo(List<string> tokens) => keyMoveTokens.AddTo(tokens, formatSettled);
}
