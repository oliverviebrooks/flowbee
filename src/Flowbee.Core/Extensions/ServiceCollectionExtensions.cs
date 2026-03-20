using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Core.Extensions;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Entry point for registering a Flowbee pipeline.
    /// </summary>
    /// <param name="services">The DI container being built.</param>
    /// <param name="pipelineName">A short identifier used in logs and alerts.</param>
    public static FlowbeeBuilder<TMessage, TEntity> AddFlowbee<TMessage, TEntity>(
        this IServiceCollection services,
        string pipelineName = "default")
        => new FlowbeeBuilder<TMessage, TEntity>(services, pipelineName);
}
