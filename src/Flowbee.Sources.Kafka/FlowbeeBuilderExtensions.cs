using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sources.Kafka;

public static class FlowbeeBuilderExtensions
{
    /// <summary>
    /// Configure and register a KafkaSource as the pipeline's message source.
    /// </summary>
    /// <example>
    /// builder.UseKafkaSource(k => k
    ///     .BootstrapServers("broker:9092")
    ///     .Topics("orders")
    ///     .GroupId("flowbee-orders")
    ///     .UseDeserializer&lt;ProtobufDeserializer&lt;OrderProto&gt;&gt;());
    /// </example>
    public static FlowbeeBuilder<TMessage, TEntity> UseKafkaSource<TMessage, TEntity>(
        this FlowbeeBuilder<TMessage, TEntity> builder,
        Action<KafkaSourceBuilder<TMessage>> configure)
    {
        var kb = new KafkaSourceBuilder<TMessage>();
        configure(kb);

        builder.AddServiceRegistration(services =>
        {
            kb.Apply(services);
            services.AddSingleton<KafkaSource<TMessage>>();
        });

        return builder.UseSource(sp => sp.GetRequiredService<KafkaSource<TMessage>>());
    }
}
