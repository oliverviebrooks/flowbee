using Flowbee.Core.Builder;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sinks.EfCore;

public static class SinkBuilderExtensions
{
    /// <summary>
    /// Add an EF Core sink. The caller must separately register IDbContextFactory&lt;TContext&gt;
    /// (e.g. via services.AddDbContextFactory&lt;MyContext&gt;(…)).
    /// </summary>
    public static SinkBuilder<TEntity> AddEfCoreSink<TEntity, TContext>(
        this SinkBuilder<TEntity> builder,
        Action<EfCoreSinkOptions>? configure = null)
        where TEntity  : class
        where TContext  : DbContext
    {
        var opts = new EfCoreSinkOptions();
        configure?.Invoke(opts);

        return builder.AddSink(sp =>
        {
            var factory = sp.GetRequiredService<IDbContextFactory<TContext>>();
            var logger  = sp.GetRequiredService<
                Microsoft.Extensions.Logging.ILogger<EfCoreSink<TEntity, TContext>>>();
            return new EfCoreSink<TEntity, TContext>(factory, opts, logger);
        });
    }
}
