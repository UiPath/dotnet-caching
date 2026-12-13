namespace UiPath.Caching.Config;

internal interface IFlavorAlias
{
    bool DelegatesToFlavor { get; }

    void Attach(CacheFactory factory);

    string? Problem();

    void Start();
}
