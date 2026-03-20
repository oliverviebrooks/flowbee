using Flowbee.Core.Builder;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Sinks.Email;

public static class SinkBuilderExtensions
{
    public static SinkBuilder<TEntity> AddEmailSink<TEntity>(
        this SinkBuilder<TEntity> builder,
        Action<EmailSinkOptions> configure)
    {
        var opts = new EmailSinkOptions();
        configure(opts);

        return builder.AddSink(sp =>
        {
            var logger = sp.GetRequiredService<
                Microsoft.Extensions.Logging.ILogger<EmailSink<TEntity>>>();
            return new EmailSink<TEntity>(opts, logger);
        });
    }
}
