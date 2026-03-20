using Flowbee.Core.Abstractions;
using Flowbee.Core.Pipeline;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Core.Builder;

/// <summary>
/// Fluent builder for IEntitySink registrations.
/// When more than one sink is added a CompositeSink is registered automatically.
/// </summary>
public sealed class SinkBuilder<TEntity>
{
    private readonly List<Action<IServiceCollection>> _registrations = new();
    private int _count;

    /// <summary>Register a concrete sink type resolved from DI.</summary>
    public SinkBuilder<TEntity> AddSink<TSink>() where TSink : class, IEntitySink<TEntity>
    {
        _registrations.Add(sc => sc.AddSingleton<TSink>());
        _count++;
        return this;
    }

    /// <summary>Register a sink instance directly.</summary>
    public SinkBuilder<TEntity> AddSink(IEntitySink<TEntity> instance)
    {
        _registrations.Add(sc => sc.AddSingleton(instance));
        _count++;
        return this;
    }

    /// <summary>Register a factory-constructed sink.</summary>
    public SinkBuilder<TEntity> AddSink(Func<IServiceProvider, IEntitySink<TEntity>> factory)
    {
        _registrations.Add(sc => sc.AddSingleton(factory));
        _count++;
        return this;
    }

    internal void Apply(IServiceCollection services)
    {
        foreach (var reg in _registrations)
            reg(services);

        if (_count == 0)
            throw new InvalidOperationException("At least one sink must be registered via SinkBuilder.");

        if (_count == 1)
        {
            // Resolve the single concrete sink as IEntitySink<TEntity>
            services.AddSingleton<IEntitySink<TEntity>>(sp =>
                sp.GetServices<IEntitySink<TEntity>>().Single());
        }
        else
        {
            // Wrap all sinks in a CompositeSink
            services.AddSingleton<IEntitySink<TEntity>>(sp =>
            {
                var sinks = sp.GetServices<IEntitySink<TEntity>>().ToList();
                return new CompositeSink<TEntity>(sinks);
            });
        }
    }
}
