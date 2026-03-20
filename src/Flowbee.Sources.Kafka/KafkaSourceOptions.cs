namespace Flowbee.Sources.Kafka;

public sealed class KafkaSourceOptions
{
    /// <summary>Comma-separated list of bootstrap broker addresses.</summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>One or more topics to subscribe to.</summary>
    public IReadOnlyList<string> Topics { get; set; } = Array.Empty<string>();

    /// <summary>Kafka consumer group ID (used when OffsetTracking = ConsumerGroup).</summary>
    public string GroupId { get; set; } = "flowbee";

    /// <summary>How offsets are tracked between restarts.</summary>
    public KafkaOffsetTracking OffsetTracking { get; set; } = KafkaOffsetTracking.ConsumerGroup;

    /// <summary>
    /// Path to the local offset file (used when OffsetTracking = LocalFile).
    /// </summary>
    public string LocalOffsetFilePath { get; set; } = "flowbee_offsets.json";

    /// <summary>
    /// Connection string for the local SQLite database
    /// (used when OffsetTracking = LocalDatabase).
    /// </summary>
    public string LocalOffsetConnectionString { get; set; } = "Data Source=flowbee_offsets.db";

    /// <summary>
    /// How long Consume() blocks waiting for a message before returning null.
    /// A shorter value means tighter age-based batch flushing.
    /// </summary>
    public TimeSpan PollTimeout { get; set; } = TimeSpan.FromMilliseconds(200);

    /// <summary>
    /// Whether to enable auto-commit in the underlying Confluent consumer.
    /// Should be false when CommitStrategy != AfterBatchReceived,
    /// but can be overridden for simple use-cases.
    /// </summary>
    public bool EnableAutoCommit { get; set; } = false;

    /// <summary>
    /// Additional raw Confluent Kafka configuration key/value pairs
    /// passed directly to the ConsumerConfig.
    /// </summary>
    public Dictionary<string, string> AdditionalConfig { get; set; } = new();

    /// <summary>
    /// Name of the DLQ topic to forward failed messages to when
    /// DlqAction.ForwardToDlq is configured.
    /// </summary>
    public string? DlqTopic { get; set; }
}
