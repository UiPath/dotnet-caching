namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the effect script of a write does beside its own token.</summary>
internal enum EffectRoom
{
    /// <summary>Nothing: the writer asked both sides before the first effect.</summary>
    Asked,

    /// <summary>It takes the proven tokens once they are due. The last effect of a write, whose side holds the witness of the first one already.</summary>
    Take,

    /// <summary>It also needs room for a witness that comes later. The first effect of a write.</summary>
    TakeAndWitness,
}
