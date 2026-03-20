using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sinks.Postgres;

public static class SinkBuilderExtensions
{
    public static SinkBuilder<TEntity> AddPostgresSink<TEntity>(
        this SinkBuilder<TEntity> builder,
        Action<PostgresSinkOptions> configure)
    {
        var opts = new PostgresSinkOptions();
        configure(opts);

        return builder.AddSink(sp =>
        {
            var logger = sp.GetRequiredService<
                Microsoft.Extensions.Logging.ILogger<NpgsqlBulkSink<TEntity>>>();
            return new NpgsqlBulkSink<TEntity>(opts, logger);
        });
    }
}
