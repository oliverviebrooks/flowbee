using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;
using Google.Protobuf;

namespace Flowbee.Serialization.Protobuf;

/// <summary>
/// Deserializes raw bytes into a Google.Protobuf IMessage using the generated
/// parser for TMessage.
/// </summary>
public sealed class ProtobufDeserializer<TMessage> : IFlowbeeDeserializer<TMessage>
    where TMessage : IMessage<TMessage>, new()
{
    private static readonly MessageParser<TMessage> _parser = new(() => new TMessage());

    public TMessage Deserialize(ReadOnlySpan<byte> data, DeserializationContext context)
        => _parser.ParseFrom(data);
}
