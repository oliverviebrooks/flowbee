namespace Flowbee.Core.Abstractions;

/// <summary>
/// Persists a batch of entities to a storage destination.
/// Implementations should be idempotent where possible.
/// </summary>
public interface IEntitySink<TEntity>
{
    Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct);
}
