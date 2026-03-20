using Flowbee.Core.Abstractions;
using Flowbee.Core.Builder;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Serialization.Protobuf;

public static class FlowbeeBuilderExtensions
{
    /// <summary>
    /// Register the built-in Protobuf deserializer for TMessage.
    /// TMessage must be a generated Google.Protobuf message type.
    /// </summary>
    public static FlowbeeBuilder<TMessage, TEntity> UseProtobufDeserializer<TMessage, TEntity>(
        this FlowbeeBuilder<TMessage, TEntity> builder)
        where TMessage : IMessage<TMessage>, new()
    {
        builder.AddServiceRegistration(services =>
            services.AddSingleton<IFlowbeeDeserializer<TMessage>,
                                  ProtobufDeserializer<TMessage>>());
        return builder;
    }
}
