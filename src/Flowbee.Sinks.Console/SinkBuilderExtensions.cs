using Flowbee.Core.Abstractions;
using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sinks.Console;

public static class SinkBuilderExtensions
{
    /// <summary>
    /// Add a console sink that serialises each entity to JSON.
    /// </summary>
    public static SinkBuilder<TEntity> AddConsoleSink<TEntity>(
        this SinkBuilder<TEntity> builder,
        Action<ConsoleSinkOptions>? configure = null)
    {
        var opts = new ConsoleSinkOptions();
        configure?.Invoke(opts);

        return builder.AddSink(sp =>
        {
            var logger = sp.GetRequiredService<
                Microsoft.Extensions.Logging.ILogger<ConsoleSink<TEntity>>>();
            return new ConsoleSink<TEntity>(opts, logger);
        });
    }
}
