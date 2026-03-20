using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sinks.MongoDB;

public static class SinkBuilderExtensions
{
    public static SinkBuilder<TEntity> AddMongoSink<TEntity>(
        this SinkBuilder<TEntity> builder,
        Action<MongoSinkOptions> configure)
    {
        var opts = new MongoSinkOptions();
        configure(opts);

        return builder.AddSink(sp =>
        {
            var logger = sp.GetRequiredService<
                Microsoft.Extensions.Logging.ILogger<MongoSink<TEntity>>>();
            return new MongoSink<TEntity>(opts, logger);
        });
    }
}
