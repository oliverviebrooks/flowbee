using System.Text.Json;
using Flowbee.Core.Abstractions;
using Flowbee.Core.Enums;
using Microsoft.Extensions.Logging;

namespace Flowbee.Sinks.Console;

public sealed class ConsoleSink<TEntity> : IEntitySink<TEntity>
{
    private static readonly JsonSerializerOptions _compact = new();
    private static readonly JsonSerializerOptions _pretty  = new() { WriteIndented = true };

    private readonly ConsoleSinkOptions _opts;
    private readonly ILogger<ConsoleSink<TEntity>> _logger;

    public ConsoleSink(ConsoleSinkOptions opts, ILogger<ConsoleSink<TEntity>> logger)
    {
        _opts   = opts;
        _logger = logger;
    }

    public Task WriteAsync(IReadOnlyList<TEntity> batch, CancellationToken ct)
    {
        var opts = _opts.Format == ConsoleOutputFormat.PrettyJson ? _pretty : _compact;

        foreach (var entity in batch)
        {
            var json = JsonSerializer.Serialize(entity, opts);
            if (_opts.LinePrefix is not null)
                System.Console.WriteLine(_opts.LinePrefix + json);
            else
                System.Console.WriteLine(json);
        }

        _logger.LogDebug("[ConsoleSink] Wrote {Count} entities.", batch.Count);
        return Task.CompletedTask;
    }
}
