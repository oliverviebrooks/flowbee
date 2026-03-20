using Flowbee.Core.Abstractions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;

namespace Flowbee.Sinks.EfCore;

/// <summary>
/// Writes a batch of TEntity to any EF Core DbContext.
/// TContext must expose a DbSet&lt;TEntity&gt;.
/// </summary>
public sealed class EfCoreSink<TEntity, TContext> : IEntitySink<TEntity>
    where TEntity  : class
    where TContext  : DbContext
{
    private readonly IDbContextFactory<TContext> _factory;
    private readonly EfCoreSinkOptions _opts;
    private readonly ILogger<EfCoreSink<TEntity, TContext>> _logger;

    public EfCoreSink(
        IDbContextFactory<TContext> factory,
        EfCoreSinkOptions opts,
        ILogger<EfCoreSink<TEntity, TContext>> logger)
    {
        _factory = factory;
        _opts    = opts;
        _logger  = logger;
    }

    public async Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        if (batch.Count == 0) return;

        await using var ctx = await _factory.CreateDbContextAsync(ct);

        await ctx.Set<TEntity>().AddRangeAsync(batch, ct);

        if (_opts.BatchSave)
        {
            await ctx.SaveChangesAsync(ct);
        }
        else
        {
            foreach (var entity in batch)
            {
                ctx.Set<TEntity>().Add(entity);
                await ctx.SaveChangesAsync(ct);
            }
        }

        _logger.LogDebug(
            "[EfCoreSink] Saved {Count} {Type} entities.",
            batch.Count, typeof(TEntity).Name);
    }
}
