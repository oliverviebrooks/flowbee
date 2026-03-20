using Flowbee.Core.Enums;

namespace Flowbee.Core.Models;

/// <summary>Full context passed to the DLQ handler on any pipeline failure.</summary>
public record DlqContext(
    DlqStage Stage,
    Exception Exception,
    string Topic,
    int AttemptNumber,

    /// <summary>Raw bytes — populated for Deserialization failures.</summary>
    byte[]? RawData = null,

    /// <summary>The deserialized message — populated for Mapping and Sink failures.</summary>
    object? DeserializedMessage = null,

    /// <summary>The mapped entity or batch — populated for Sink failures.</summary>
    object? MappedEntity = null
);
