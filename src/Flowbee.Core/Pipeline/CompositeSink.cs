using Flowbee.Core.Abstractions;

namespace Flowbee.Core.Pipeline;

/// <summary>
/// Fans a batch out to multiple IEntitySink implementations.
/// Built automatically by SinkBuilder when more than one sink is registered.
/// </summary>
public sealed class CompositeSink<TEntity> : IEntitySink<TEntity>
{
    private readonly IReadOnlyList<IEntitySink<TEntity>> _sinks;

    public CompositeSink(IReadOnlyList<IEntitySink<TEntity>> sinks) => _sinks = sinks;

    public Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
        => Task.WhenAll(_sinks.Select(s => s.WriteAsync(batch, ct)));
}
