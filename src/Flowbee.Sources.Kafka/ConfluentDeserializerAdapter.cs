using Confluent.Kafka;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;

namespace Flowbee.Sources.Kafka;

/// <summary>
/// Adapts a Confluent IDeserializer&lt;T&gt; to Flowbee's IFlowbeeDeserializer&lt;T&gt;.
/// Use this when you already have a Confluent serializer (e.g. the Avro one).
/// </summary>
public sealed class ConfluentDeserializerAdapter<T> : IFlowbeeDeserializer<T>
{
    private readonly IDeserializer<T> _inner;

    public ConfluentDeserializerAdapter(IDeserializer<T> inner) => _inner = inner;

    public T Deserialize(ReadOnlySpan<byte> data, DeserializationContext context)
    {
        // Confluent's deserializer needs a SerializationContext; we map ours across.
        var confluentCtx = new Confluent.Kafka.SerializationContext(
            MessageComponentType.Value,
            context.Topic);

        return _inner.Deserialize(data, isNull: false, confluentCtx);
    }
}
