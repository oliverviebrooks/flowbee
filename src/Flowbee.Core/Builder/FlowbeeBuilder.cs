using Flowbee.Core.Abstractions;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Flowbee.Core.Pipeline;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Flowbee.Core.Builder;

/// <summary>
/// Fluent builder that wires a complete Flowbee pipeline into an IServiceCollection.
/// </summary>
/// <example>
/// services.AddFlowbee&lt;MyMessage, MyEntity&gt;("orders")
///     .UseSource&lt;KafkaSource&lt;MyMessage&gt;&gt;()
///     .UseMapper((msg, ctx) => new MyEntity { … })
///     .ConfigureBatch(b => b.MaxSize = 200)
///     .ConfigureDlq(d => d.DefaultAction(DlqAction.RetryThenAlert).MaxRetries(5))
///     .ConfigureSinks(s => s.AddSink&lt;MongoSink&lt;MyEntity&gt;&gt;()
///                           .AddSink&lt;ConsoleSink&lt;MyEntity&gt;&gt;())
///     .Register();
/// </example>
public sealed class FlowbeeBuilder<TMessage, TEntity>
{
    private readonly IServiceCollection _services;
    private readonly FlowbeeOptions _options;

    private Action<IServiceCollection>? _sourceRegistration;
    private Action<IServiceCollection>? _mapperRegistration;
    private readonly DlqBuilder _dlqBuilder = new();
    private readonly SinkBuilder<TEntity> _sinkBuilder = new();
    private readonly List<Action<IServiceCollection>> _extraRegistrations = new();

    internal FlowbeeBuilder(IServiceCollection services, string pipelineName)
    {
        _services = services;
        _options  = new FlowbeeOptions { PipelineName = pipelineName };
    }

    // ── Extension hook ──────────────────────────────────────────────────────

    /// <summary>
    /// Allows external packages (e.g. Flowbee.Sources.Kafka) to push additional
    /// DI registrations that should be applied before the pipeline is built.
    /// </summary>
    public FlowbeeBuilder<TMessage, TEntity> AddServiceRegistration(
        Action<IServiceCollection> registration)
    {
        _extraRegistrations.Add(registration);
        return this;
    }

    // ── Source ──────────────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> UseSource<TSource>()
        where TSource : class, IMessageSource<TMessage>
    {
        _sourceRegistration = sc => sc.AddSingleton<IMessageSource<TMessage>, TSource>();
        return this;
    }

    public FlowbeeBuilder<TMessage, TEntity> UseSource(IMessageSource<TMessage> instance)
    {
        _sourceRegistration = sc => sc.AddSingleton(instance);
        return this;
    }

    public FlowbeeBuilder<TMessage, TEntity> UseSource(
        Func<IServiceProvider, IMessageSource<TMessage>> factory)
    {
        _sourceRegistration = sc => sc.AddSingleton(factory);
        return this;
    }

    // ── Mapper ──────────────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> UseMapper<TMapper>()
        where TMapper : class, IMessageMapper<TMessage, TEntity>
    {
        _mapperRegistration = sc => sc.AddSingleton<IMessageMapper<TMessage, TEntity>, TMapper>();
        return this;
    }

    public FlowbeeBuilder<TMessage, TEntity> UseMapper(
        Func<TMessage, MappingContext, TEntity> mapFn)
    {
        _mapperRegistration = sc =>
            sc.AddSingleton<IMessageMapper<TMessage, TEntity>>(
                new LambdaMapper<TMessage, TEntity>(mapFn));
        return this;
    }

    // ── Batch ───────────────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> ConfigureBatch(Action<BatchOptions> configure)
    {
        configure(_options.Batch);
        return this;
    }

    // ── Commit strategy ─────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> UseCommitStrategy(CommitStrategy strategy)
    {
        _options.CommitStrategy = strategy;
        return this;
    }

    // ── DLQ ─────────────────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> ConfigureDlq(Action<DlqBuilder> configure)
    {
        configure(_dlqBuilder);
        return this;
    }

    // ── Sinks ────────────────────────────────────────────────────────────────

    public FlowbeeBuilder<TMessage, TEntity> ConfigureSinks(Action<SinkBuilder<TEntity>> configure)
    {
        configure(_sinkBuilder);
        return this;
    }

    // ── Register ─────────────────────────────────────────────────────────────

    /// <summary>
    /// Finalises all registrations and adds the pipeline as a hosted BackgroundService.
    /// Call this last.
    /// </summary>
    public IServiceCollection Register()
    {
        if (_sourceRegistration is null)
            throw new InvalidOperationException(
                $"[Flowbee:{_options.PipelineName}] No source registered. Call UseSource(…).");

        if (_mapperRegistration is null)
            throw new InvalidOperationException(
                $"[Flowbee:{_options.PipelineName}] No mapper registered. Call UseMapper(…).");

        // Copy the built DlqOptions into the shared FlowbeeOptions
        _options.Dlq = _dlqBuilder.Options;

        // Extra registrations from extension packages (e.g. Kafka source options)
        foreach (var reg in _extraRegistrations)
            reg(_services);

        // Source + mapper
        _sourceRegistration(_services);
        _mapperRegistration(_services);

        // Sinks (CompositeSink built automatically if >1)
        _sinkBuilder.Apply(_services);

        // DLQ alert senders
        _dlqBuilder.Apply(_services);

        // Built-in log alert sender (always present)
        _services.AddSingleton<LogAlertSender>();

        // Resolve IAlertSender: wrap all registered senders + the built-in log sender
        _services.AddSingleton<IAlertSender>(sp =>
        {
            var extras = sp.GetServices<IAlertSender>().ToList();
            var log    = sp.GetRequiredService<LogAlertSender>();

            var all = new List<IAlertSender> { log };
            all.AddRange(extras);

            return all.Count == 1
                ? (IAlertSender)all[0]
                : new CompositeAlertSender(all);
        });

        // DLQ handler
        _services.AddSingleton<IDlqHandler, DefaultDlqHandler>();

        // Pipeline options (singleton keyed on the concrete options object)
        _services.AddSingleton(_options);

        // Pipeline itself as a hosted service
        _services.AddSingleton<FlowbeePipeline<TMessage, TEntity>>();
        _services.AddSingleton<IHostedService>(sp =>
            sp.GetRequiredService<FlowbeePipeline<TMessage, TEntity>>());

        return _services;
    }
}
