namespace UiPath.Caching.Migration;

/// <summary>Why a hash is promoted, which decides what the caller is handed back.</summary>
internal enum HashPromotionFlavour
{
    /// <summary>A read-through: the caller wants the hash, and gets it from N when it is there.</summary>
    Read,

    /// <summary>A field merge or a mover pass: the caller wants L gone, and gets the status alone.</summary>
    Ensure,

    /// <summary>The last try of a field merge: as <see cref="Ensure"/>, and an L that is still beside its whole copy is deleted.</summary>
    Finish,

    /// <summary>A write on the way back that replaces the whole hash: as <see cref="Ensure"/>, and an N that no read can serve is deleted.</summary>
    Replace,
}
