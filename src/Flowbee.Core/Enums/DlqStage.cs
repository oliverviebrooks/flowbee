namespace Flowbee.Core.Enums;

/// <summary>The pipeline stage at which a failure occurred.</summary>
public enum DlqStage
{
    /// <summary>The source could not deserialize the raw bytes into TMessage.</summary>
    Deserialization,

    /// <summary>The mapper could not convert TMessage into TEntity.</summary>
    Mapping,

    /// <summary>The sink failed to persist the batch.</summary>
    Sink,
}
