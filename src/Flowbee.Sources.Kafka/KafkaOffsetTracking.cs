namespace Flowbee.Sources.Kafka;

public enum KafkaOffsetTracking
{
    /// <summary>Use Kafka consumer groups (server-side offset management).</summary>
    ConsumerGroup,

    /// <summary>Store committed offsets in a local file.</summary>
    LocalFile,

    /// <summary>Store committed offsets in a local SQLite database.</summary>
    LocalDatabase,

    /// <summary>
    /// The application controls all offset storage.
    /// AcknowledgeAsync / NackAsync are no-ops from the source's perspective.
    /// </summary>
    Manual,
}
