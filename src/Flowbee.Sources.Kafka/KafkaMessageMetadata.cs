using Confluent.Kafka;

namespace Flowbee.Sources.Kafka;

/// <summary>
/// Kafka-specific metadata stored in IncomingMessage.SourceMetadata.
/// Provides access to the raw ConsumeResult for offset management.
/// </summary>
public sealed class KafkaMessageMetadata
{
    public string Topic     { get; init; } = string.Empty;
    public int    Partition { get; init; }
    public long   Offset    { get; init; }

    /// <summary>
    /// The full Confluent ConsumeResult, retained so AcknowledgeAsync can
    /// call StoreOffset / Commit against the correct partition.
    /// </summary>
    internal object? ConsumeResult { get; init; }
}
