namespace UiPath.Caching.Migration;

/// <summary>One control-checked command of a hash write form; a form is a list of these.</summary>
internal enum HashWriteStep
{
    /// <summary>HSETC on Src (L forward, N in reverse), with no fence.</summary>
    SrcWrite,

    /// <summary>SRCDEL on Src: L forward, N in reverse.</summary>
    SrcDel,

    /// <summary>HDELC on Src (L forward, N in reverse), with no fence.</summary>
    SrcFieldsDel,

    /// <summary>HSETC on the target, replacing its fence: N under G forward, L under GL in reverse.</summary>
    DstWrite,

    /// <summary>HSETC setm on N: the whole replace and the supersession marker of L in one script.</summary>
    DstWriteMarked,

    /// <summary>BUMP(G, N, del) forward, BUMP(GL, L, del) in reverse.</summary>
    BumpDel,

    /// <summary>HDELC on the target, replacing its fence: N under G forward, L under GL in reverse.</summary>
    DstFieldsDel,

    /// <summary>The standard write of done: HSETC on N with no fence.</summary>
    StandardWrite,

    /// <summary>The standard <c>DEL N</c> of done.</summary>
    StandardDel,

    /// <summary>The standard field delete of done: HDELC on N with no fence.</summary>
    StandardFieldsDel,
}
