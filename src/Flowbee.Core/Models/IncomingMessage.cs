namespace Flowbee.Core.Models;

/// <summary>A successfully deserialized message from a source.</summary>
public record IncomingMessage<TMessage>(
    TMessage Payload,
    string Topic,
    string? Key,
    IReadOnlyDictionary<string, string> Headers,

    /// <summary>
    /// Source-specific metadata (e.g. KafkaMessageMetadata, RabbitMqProperties).
    /// Cast to the concrete type in source-specific code.
    /// </summary>
    object SourceMetadata
);
