namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The writer programs of an instance move, one per state and cache kind, after WProg in Mv4.tla.</summary>
internal enum InstanceWriteProgram
{
    /// <summary>The state closes the write: Closed in the model.</summary>
    Closed,

    /// <summary>Off: PSET or PDEL of the source copy.</summary>
    PlainSource,

    /// <summary>Preparing and switching: SSET or SDEL of the source copy, then CHKC on the destination.</summary>
    CheckedSource,

    /// <summary>Forward two-copy, origin-backed write and every delete: SDEL of the source copy, then BUMP of the destination, each witnessed.</summary>
    SourceThenTarget,

    /// <summary>Forward two-copy, no-origin write: BUMP of the destination with the marker, SDEL of the source copy, each witnessed, then UNMK.</summary>
    MarkedTarget,

    /// <summary>Done before the source is swept: SDEL of the source copy, then PSET or PDEL of the destination.</summary>
    SweptTarget,

    /// <summary>Done and swept: PSET or PDEL of the destination.</summary>
    PlainTarget,

    /// <summary>Reverse, preparing: the write or delete of the destination copy, then BUMP of the source with a delete, each witnessed.</summary>
    Returning,

    /// <summary>Reverse two-copy, origin-backed write and every delete: SDEL of the destination, then BUMP of the source, each witnessed.</summary>
    TargetThenSource,

    /// <summary>Reverse two-copy, no-origin write: BUMP of the source with the marker, SDEL of the destination copy, each witnessed, then UNMK.</summary>
    MarkedSource,
}
