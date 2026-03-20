using Flowbee.Core.Abstractions;
using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sources.Kafka;

/// <summary>
/// Fluent builder for KafkaSource options, returned from UseKafkaSource().
/// </summary>
public sealed class KafkaSourceBuilder<TMessage>
{
    internal KafkaSourceOptions Options { get; } = new();
    private Action<IServiceCollection>? _deserializerRegistration;

    public KafkaSourceBuilder<TMessage> BootstrapServers(string servers)
    {
        Options.BootstrapServers = servers;
        return this;
    }

    public KafkaSourceBuilder<TMessage> Topics(params string[] topics)
    {
        Options.Topics = topics;
        return this;
    }

    public KafkaSourceBuilder<TMessage> GroupId(string groupId)
    {
        Options.GroupId = groupId;
        return this;
    }

    public KafkaSourceBuilder<TMessage> OffsetTracking(KafkaOffsetTracking tracking)
    {
        Options.OffsetTracking = tracking;
        return this;
    }

    public KafkaSourceBuilder<TMessage> LocalOffsetFile(string path)
    {
        Options.LocalOffsetFilePath = path;
        return this;
    }

    public KafkaSourceBuilder<TMessage> PollTimeout(TimeSpan timeout)
    {
        Options.PollTimeout = timeout;
        return this;
    }

    public KafkaSourceBuilder<TMessage> DlqTopic(string topic)
    {
        Options.DlqTopic = topic;
        return this;
    }

    public KafkaSourceBuilder<TMessage> UseDeserializer<TDeserializer>()
        where TDeserializer : class, IFlowbeeDeserializer<TMessage>
    {
        _deserializerRegistration =
            sc => sc.AddSingleton<IFlowbeeDeserializer<TMessage>, TDeserializer>();
        return this;
    }

    public KafkaSourceBuilder<TMessage> UseDeserializer(IFlowbeeDeserializer<TMessage> instance)
    {
        _deserializerRegistration =
            sc => sc.AddSingleton(instance);
        return this;
    }

    internal void Apply(IServiceCollection services)
    {
        services.AddSingleton(Options);

        if (_deserializerRegistration is not null)
            _deserializerRegistration(services);
        // else: caller must register IFlowbeeDeserializer<TMessage> separately
    }
}
